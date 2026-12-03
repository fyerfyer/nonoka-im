package biz

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/fyerfyer/nonoka-im/internal/conf"

	"github.com/go-kratos/kratos/v2/errors"
	jwt5 "github.com/golang-jwt/jwt/v5"
	"golang.org/x/crypto/bcrypt"
)

type User struct {
	ID        int64
	Username  string
	Password  string
	CreatedAt time.Time
	UpdatedAt time.Time
}

type AuthRepo interface {
	CreateUser(ctx context.Context, u *User) (*User, error)
	GetUserByUsername(ctx context.Context, username string) (*User, error)
	GetUserByID(ctx context.Context, id int64) (*User, error)
	SearchUsersByPrefix(ctx context.Context, prefix string, limit int32) ([]*User, error)
	// Refresh tokens are opaque random strings; only their SHA-256 hash is
	// stored in Redis under im:refresh:{user_id}:{device_id} with a TTL.
	SaveRefreshTokenHash(ctx context.Context, userID int64, deviceID, hash string, ttl time.Duration) error
	// GetRefreshTokenHash returns the stored hash; errors.Is(err,
	// errors.IsNotFound) reports a missing/expired token.
	GetRefreshTokenHash(ctx context.Context, userID int64, deviceID string) (string, error)
	DeleteRefreshToken(ctx context.Context, userID int64, deviceID string) error
	// RotateRefreshToken atomically replaces oldHash with newHash only when
	// the stored value still matches oldHash. Exactly one concurrent refresh
	// can win; losers must treat the presented token as already rotated.
	RotateRefreshToken(ctx context.Context, userID int64, deviceID, oldHash, newHash string, ttl time.Duration) (bool, error)
}

type AuthUsecase struct {
	repo      AuthRepo
	jwtSecret []byte
	tokenTTL  time.Duration
	// refreshTTL is how long a refresh token stays valid (rotation window).
	refreshTTL time.Duration
	// bcryptCost is the hashing cost for new passwords (bcrypt.DefaultCost
	// unless overridden; tests lower it to reduce CPU load).
	bcryptCost int
}

func NewAuthUsecase(repo AuthRepo, authConf *conf.Auth) *AuthUsecase {
	ttl := 7 * 24 * time.Hour
	refreshTTL := 30 * 24 * time.Hour
	if authConf.TokenTtl != nil {
		ttl = authConf.TokenTtl.AsDuration()
	}
	if authConf.RefreshTokenTtl != nil {
		refreshTTL = authConf.RefreshTokenTtl.AsDuration()
	}
	bcryptCost := bcrypt.DefaultCost
	if c := int(authConf.BcryptCost); c >= bcrypt.MinCost && c <= bcrypt.MaxCost {
		bcryptCost = c
	}
	return &AuthUsecase{
		repo:       repo,
		jwtSecret:  []byte(authConf.JwtSecret),
		tokenTTL:   ttl,
		refreshTTL: refreshTTL,
		bcryptCost: bcryptCost,
	}
}

// SearchUsers returns users whose username starts with prefix. An empty
// prefix is treated as "no query" and yields an empty result. The limit is
// bounded to 1..100 with a default of 20.
func (uc *AuthUsecase) SearchUsers(ctx context.Context, prefix string, limit int32) ([]*User, error) {
	prefix = strings.TrimSpace(prefix)
	if prefix == "" {
		return []*User{}, nil
	}
	if limit <= 0 || limit > 100 {
		limit = 20
	}
	return uc.repo.SearchUsersByPrefix(ctx, prefix, limit)
}

func validateUsername(username string) error {
	if !utf8.ValidString(username) {
		return errors.BadRequest("INVALID_USERNAME", "username must be valid UTF-8")
	}
	// users.username is varchar(50) in PostgreSQL, which limits characters
	// rather than bytes, so the rune count is the right bound.
	n := utf8.RuneCountInString(username)
	if n < 3 || n > 50 {
		return errors.BadRequest("INVALID_USERNAME", "username must be 3-50 characters")
	}
	for _, r := range username {
		if unicode.IsLetter(r) || unicode.IsDigit(r) || r == '_' || r == '.' || r == '-' {
			continue
		}
		return errors.BadRequest("INVALID_USERNAME", "username may contain letters, digits, _, . and -")
	}
	return nil
}

func validatePassword(password string) error {
	if len(password) < 8 || len(password) > 128 {
		return errors.BadRequest("WEAK_PASSWORD", "password must be 8-128 characters")
	}
	if strings.TrimSpace(password) == "" {
		return errors.BadRequest("WEAK_PASSWORD", "password must not be blank")
	}
	return nil
}

func (uc *AuthUsecase) Register(ctx context.Context, username, password string) (*User, error) {
	username = strings.TrimSpace(username)
	if err := validateUsername(username); err != nil {
		return nil, err
	}
	if err := validatePassword(password); err != nil {
		return nil, err
	}
	// Pre-check if username already exists to return a friendly error
	existing, err := uc.repo.GetUserByUsername(ctx, username)
	if err != nil && !errors.Is(err, errors.NotFound("USER_NOT_FOUND", "user not found")) {
		return nil, err
	}
	if existing != nil {
		return nil, errors.BadRequest("USERNAME_EXISTS", "username already exists")
	}

	hashedPassword, err := bcrypt.GenerateFromPassword([]byte(password), uc.bcryptCost)
	if err != nil {
		return nil, err
	}

	user := &User{
		Username: username,
		Password: string(hashedPassword),
	}
	return uc.repo.CreateUser(ctx, user)
}

// generateRefreshToken returns a new opaque refresh token (32 random bytes
// as hex) and the SHA-256 hex hash that is persisted in Redis. Only the
// hash is stored so a leaked Redis value cannot be replayed directly.
func generateRefreshToken() (token, hash string, err error) {
	buf := make([]byte, 32)
	if _, err := rand.Read(buf); err != nil {
		return "", "", err
	}
	token = hex.EncodeToString(buf)
	sum := sha256.Sum256([]byte(token))
	hash = hex.EncodeToString(sum[:])
	return token, hash, nil
}

func (uc *AuthUsecase) signAccessToken(user *User, deviceID string) (string, error) {
	now := time.Now()
	claims := jwt5.MapClaims{
		// IDs are strings so tokens remain exact above 2^53; authn.Int64
		// also accepts numeric claims from older tokens.
		"user_id":   strconv.FormatInt(user.ID, 10),
		"username":  user.Username,
		"device_id": deviceID,
		"iat":       now.Unix(),
		"exp":       now.Add(uc.tokenTTL).Unix(),
	}

	token := jwt5.NewWithClaims(jwt5.SigningMethodHS256, claims)
	return token.SignedString(uc.jwtSecret)
}

// issueTokenPair signs a new access token and persists a rotated refresh
// token for the user's device, replacing any previous one.
func (uc *AuthUsecase) issueTokenPair(ctx context.Context, user *User, deviceID string) (accessToken, refreshToken string, err error) {
	accessToken, err = uc.signAccessToken(user, deviceID)
	if err != nil {
		return "", "", err
	}

	refreshToken, hash, err := generateRefreshToken()
	if err != nil {
		return "", "", err
	}
	if err := uc.repo.SaveRefreshTokenHash(ctx, user.ID, deviceID, hash, uc.refreshTTL); err != nil {
		return "", "", err
	}
	return accessToken, refreshToken, nil
}

func (uc *AuthUsecase) Login(ctx context.Context, username, password, deviceID string) (int64, string, string, error) {
	user, err := uc.repo.GetUserByUsername(ctx, username)
	if err != nil {
		// Return vague error to prevent user enumeration attacks
		return 0, "", "", errors.Unauthorized("AUTH_FAILED", "invalid username or password")
	}

	err = bcrypt.CompareHashAndPassword([]byte(user.Password), []byte(password))
	if err != nil {
		return 0, "", "", errors.Unauthorized("AUTH_FAILED", "invalid username or password")
	}

	accessToken, refreshToken, err := uc.issueTokenPair(ctx, user, deviceID)
	if err != nil {
		return 0, "", "", err
	}
	return user.ID, accessToken, refreshToken, nil
}

// Refresh validates a presented refresh token against the stored hash and,
// on success, rotates the pair: the old refresh token is deleted and a new
// access/refresh token pair is issued for the same device.
func (uc *AuthUsecase) Refresh(ctx context.Context, userID int64, deviceID, refreshToken string) (int64, string, string, error) {
	if refreshToken == "" {
		return 0, "", "", errors.Unauthorized("INVALID_REFRESH_TOKEN", "refresh token required")
	}

	user, err := uc.repo.GetUserByID(ctx, userID)
	if err != nil {
		return 0, "", "", errors.Unauthorized("INVALID_REFRESH_TOKEN", "invalid or expired refresh token")
	}

	// Build the replacement pair first. The Redis compare-and-swap below is
	// the single point that decides whether this request owns the rotation.
	accessToken, err := uc.signAccessToken(user, deviceID)
	if err != nil {
		return 0, "", "", err
	}
	newRefreshToken, newHash, err := generateRefreshToken()
	if err != nil {
		return 0, "", "", err
	}
	sum := sha256.Sum256([]byte(refreshToken))
	oldHash := hex.EncodeToString(sum[:])
	rotated, err := uc.repo.RotateRefreshToken(ctx, userID, deviceID, oldHash, newHash, uc.refreshTTL)
	if err != nil {
		return 0, "", "", err
	}
	if !rotated {
		return 0, "", "", errors.Unauthorized("INVALID_REFRESH_TOKEN", "invalid or expired refresh token")
	}
	return user.ID, accessToken, newRefreshToken, nil
}

// Logout revokes the refresh token of a device. It is idempotent: revoking
// a token that does not exist is not an error.
func (uc *AuthUsecase) Logout(ctx context.Context, userID int64, deviceID string) error {
	return uc.repo.DeleteRefreshToken(ctx, userID, deviceID)
}
