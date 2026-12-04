# Security policy

## Supported versions

Nonoka IM follows the 1.x release line. Security fixes are applied to the current `main` branch and the latest stable 1.x release. Older tags, forks and third-party deployments are not supported unless a maintainer states otherwise in a release note.

| Version                | Supported         |
| ---------------------- | ----------------- |
| `1.x` / latest release | Yes               |
| Older tags             | No, upgrade first |

## Reporting a vulnerability

Please report suspected vulnerabilities privately through GitHub Security Advisories:

<https://github.com/fyerfyer/nonoka-im/security/advisories/new>

Do **not** open a public issue, discussion or pull request that contains a working exploit or sensitive details. If the advisory form is unavailable, contact the maintainers through the repository profile and ask for a private channel.

Include as much of the following as you can:

- affected commit/tag and deployment topology;
- the vulnerability class and affected component (gateway, auth/OpenFGA, message storage, agent tools/MCP, bot webhook delivery, web client, SDK);
- reproduction steps or a minimal proof of concept;
- impact and required attacker position (unauthenticated, any user, group member, platform admin, etc.);
- relevant logs with secrets and personal data removed;
- any suggested fix or mitigation.

We will acknowledge the report on a best-effort basis, investigate it and coordinate disclosure with you. Please allow time for a fix and a release before publishing details.

## Scope

High-value areas include:

- authentication, JWT/refresh-token handling and OpenFGA authorization;
- topic/conversation isolation and cross-tenant data access;
- SSRF or credential leakage through MCP connections and bot Webhooks;
- Agent tool authorization, approval bypass and prompt/tool injection that crosses a trust boundary;
- secret handling in logs, audit records or API responses;
- file upload/download and signed media URLs.

The following are generally out of scope: denial of service against your own local demo, missing hardening headers with no demonstrated impact, and vulnerabilities in unsupported third-party deployments.

## Safe harbor

We will not pursue legal action against researchers who make a good-faith effort to avoid privacy violations, data destruction and service disruption, and who report findings privately and give us reasonable time to respond.
