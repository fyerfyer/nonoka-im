"use client";

import { useMemo, useState } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { toast } from "sonner";
import {
  CirclePlus,
  Eye,
  KeyRound,
  Loader2,
  Pencil,
  Power,
  PowerOff,
  Radar,
  Search,
  Sparkles,
  Star,
  Trash2,
} from "lucide-react";
import {
  agentApi,
  AppError,
  type Model,
  type ModelInput,
  type ModelUpdate,
  type ProbeModel,
} from "@/lib/api/agents";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Badge } from "@/components/ui/badge";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog";
import { cn } from "@/lib/utils";

function errorText(err: unknown): string {
  return err instanceof Error ? err.message : "Request failed";
}

function compactNumber(value: number): string {
  if (!value) return "-";
  if (value >= 1_000_000) return `${(value / 1_000_000).toFixed(1)}M`;
  if (value >= 1_000) return `${Math.round(value / 1_000)}K`;
  return String(value);
}

type ReasoningEffort =
  | ""
  | "none"
  | "minimal"
  | "low"
  | "medium"
  | "high"
  | "max";

interface ModelFormState {
  modelKey: string;
  provider: string;
  baseUrl: string;
  keyRef: string;
  displayName: string;
  icon: string;
  contextWindow: string;
  maxOutputTokens: string;
  supportsTools: boolean;
  supportsVision: boolean;
  supportsReasoning: boolean;
  inputPricePerMTok: string;
  outputPricePerMTok: string;
  inputCacheReadPricePerMTok: string;
  maxTokensField: "max_tokens" | "max_completion_tokens";
  reasoningEffort: ReasoningEffort;
  enabled: boolean;
  curated: boolean;
  recommended: boolean;
}

const emptyModelForm: ModelFormState = {
  modelKey: "",
  provider: "",
  baseUrl: "",
  keyRef: "",
  displayName: "",
  icon: "",
  contextWindow: "",
  maxOutputTokens: "4096",
  supportsTools: true,
  supportsVision: false,
  supportsReasoning: false,
  inputPricePerMTok: "0",
  outputPricePerMTok: "0",
  inputCacheReadPricePerMTok: "0",
  maxTokensField: "max_tokens",
  reasoningEffort: "",
  enabled: true,
  curated: true,
  recommended: false,
};

function numberValue(value: string): number {
  const parsed = Number(value);
  return Number.isFinite(parsed) && parsed > 0 ? parsed : 0;
}

function priceValue(value: string): number {
  const parsed = Number(value);
  return Number.isFinite(parsed) && parsed >= 0 ? parsed : 0;
}

function modelForm(model: Model): ModelFormState {
  return {
    modelKey: model.modelKey,
    provider: model.provider,
    baseUrl: model.baseUrl ?? "",
    keyRef: model.keyRef ?? "",
    displayName: model.displayName || model.modelKey,
    icon: model.icon ?? "",
    contextWindow: model.contextWindow ? String(model.contextWindow) : "",
    maxOutputTokens: String(model.maxOutputTokens || 4096),
    supportsTools: model.supportsTools,
    supportsVision: model.supportsVision,
    supportsReasoning: model.supportsReasoning,
    inputPricePerMTok: String(model.inputPricePerMtok ?? 0),
    outputPricePerMTok: String(model.outputPricePerMtok ?? 0),
    inputCacheReadPricePerMTok: String(model.inputCacheReadPricePerMtok ?? 0),
    maxTokensField:
      model.maxTokensField === "max_completion_tokens"
        ? "max_completion_tokens"
        : "max_tokens",
    reasoningEffort: (model.reasoningEffort || "") as ReasoningEffort,
    enabled: model.enabled,
    curated: model.curated,
    recommended: model.recommended,
  };
}

function toModelInput(form: ModelFormState): ModelInput {
  const modelKey = form.modelKey.trim();
  return {
    modelKey,
    provider: form.provider.trim(),
    baseUrl: form.baseUrl.trim(),
    keyRef: form.keyRef.trim(),
    displayName: form.displayName.trim() || modelKey,
    icon: form.icon.trim(),
    contextWindow: numberValue(form.contextWindow),
    maxOutputTokens: numberValue(form.maxOutputTokens) || 4096,
    supportsTools: form.supportsTools,
    supportsVision: form.supportsVision,
    supportsReasoning: form.supportsReasoning,
    inputPricePerMtok: priceValue(form.inputPricePerMTok),
    outputPricePerMtok: priceValue(form.outputPricePerMTok),
    inputCacheReadPricePerMtok: priceValue(form.inputCacheReadPricePerMTok),
    maxTokensField: form.maxTokensField,
    reasoningEffort: form.reasoningEffort,
    enabled: form.enabled,
    curated: form.curated,
    recommended: form.recommended,
  };
}

function Field({
  label,
  hint,
  children,
}: {
  label: string;
  hint?: string;
  children: React.ReactNode;
}) {
  return (
    <label className="block text-xs font-medium">
      {label}
      <div className="mt-1">{children}</div>
      {hint && (
        <span className="text-muted-foreground mt-1 block text-[10px] font-normal">
          {hint}
        </span>
      )}
    </label>
  );
}

function Checkbox({
  label,
  checked,
  onChange,
}: {
  label: string;
  checked: boolean;
  onChange: (checked: boolean) => void;
}) {
  return (
    <label className="flex items-center gap-1.5 text-xs">
      <input
        type="checkbox"
        className="h-3.5 w-3.5"
        checked={checked}
        onChange={(event) => onChange(event.target.checked)}
      />
      {label}
    </label>
  );
}

function ProbePanel({
  provider,
  baseUrl,
  keyRef,
  onPick,
}: {
  provider: string;
  baseUrl: string;
  keyRef: string;
  onPick: (model: ProbeModel) => void;
}) {
  const probe = useMutation({
    mutationFn: () =>
      agentApi.probeModels({
        provider: provider.trim(),
        baseUrl: baseUrl.trim(),
        keyRef: keyRef.trim(),
      }),
  });

  return (
    <div className="bg-muted/20 rounded-lg border p-3">
      <div className="flex flex-wrap items-start justify-between gap-2">
        <div>
          <p className="text-xs font-medium">Discover models</p>
          <p className="text-muted-foreground mt-0.5 text-[10px]">
            Calls <span className="font-mono">GET /models</span> with the
            configured key reference. Pick a result to fill the catalog entry.
          </p>
        </div>
        <Button
          type="button"
          size="xs"
          variant="outline"
          disabled={probe.isPending || !baseUrl.trim()}
          onClick={() => probe.mutate()}
        >
          {probe.isPending ? <Loader2 className="animate-spin" /> : <Radar />}
          Probe
        </Button>
      </div>

      {probe.isError && (
        <p className="text-destructive mt-2 text-[11px]">
          {errorText(probe.error)}
        </p>
      )}

      {probe.isSuccess && probe.data.models.length === 0 && (
        <p className="text-muted-foreground mt-2 text-[11px]">
          The endpoint returned no models. Check the base URL and key.
        </p>
      )}

      {probe.isSuccess && probe.data.models.length > 0 && (
        <div className="bg-background mt-2 max-h-44 overflow-y-auto rounded-md border">
          {probe.data.models.map((model) => (
            <button
              key={model.modelKey}
              type="button"
              className="hover:bg-muted flex w-full items-center justify-between gap-3 border-b px-2.5 py-1.5 text-left last:border-0"
              onClick={() => onPick(model)}
            >
              <span className="min-w-0 flex-1 truncate font-mono text-[11px]">
                {model.modelKey}
              </span>
              <span className="text-muted-foreground flex shrink-0 items-center gap-1 text-[10px]">
                {model.contextWindow > 0 && (
                  <span>{compactNumber(model.contextWindow)} ctx</span>
                )}
                {model.supportsVision && <span>· vision</span>}
              </span>
            </button>
          ))}
        </div>
      )}

      {probe.isSuccess && !probe.data.keyConfigured && (
        <p className="text-warning mt-2 text-[11px]">
          The key reference did not resolve, so the probe ran without
          credentials.
        </p>
      )}
    </div>
  );
}

function ModelFields({
  value,
  onChange,
  probe,
}: {
  value: ModelFormState;
  onChange: (next: ModelFormState) => void;
  probe?: React.ReactNode;
}) {
  const patch = (next: Partial<ModelFormState>) =>
    onChange({ ...value, ...next });

  return (
    <div className="space-y-4">
      <div className="space-y-2.5">
        <div className="grid gap-3 sm:grid-cols-2">
          <Field
            label="Provider"
            hint="Lowercase provider label, e.g. deepseek."
          >
            <Input
              value={value.provider}
              placeholder="deepseek"
              onChange={(event) => patch({ provider: event.target.value })}
            />
          </Field>
          <Field label="Model key" hint="The model ID sent to the provider.">
            <Input
              value={value.modelKey}
              placeholder="deepseek-chat"
              onChange={(event) => patch({ modelKey: event.target.value })}
            />
          </Field>
        </div>
        <Field
          label="Base URL"
          hint="OpenAI-compatible endpoint, including /v1 when required."
        >
          <Input
            value={value.baseUrl}
            placeholder="https://api.deepseek.com/v1"
            onChange={(event) => patch({ baseUrl: event.target.value })}
          />
        </Field>
        <Field
          label="Key reference"
          hint="Environment variable name on the gateway. Secret values are never displayed."
        >
          <Input
            value={value.keyRef}
            placeholder="DEEPSEEK_API_KEY"
            onChange={(event) => patch({ keyRef: event.target.value })}
          />
        </Field>
        {probe}
      </div>

      <div className="grid gap-3 sm:grid-cols-2">
        <Field label="Display name">
          <Input
            value={value.displayName}
            placeholder={value.modelKey || "DeepSeek Chat"}
            onChange={(event) => patch({ displayName: event.target.value })}
          />
        </Field>
        <Field label="Icon (emoji or short label)">
          <Input
            value={value.icon}
            placeholder="🧠"
            onChange={(event) => patch({ icon: event.target.value })}
          />
        </Field>
      </div>

      <div className="grid gap-3 sm:grid-cols-2">
        <Field label="Context window (tokens)">
          <Input
            type="number"
            min={0}
            value={value.contextWindow}
            placeholder="128000"
            onChange={(event) => patch({ contextWindow: event.target.value })}
          />
        </Field>
        <Field label="Max output tokens">
          <Input
            type="number"
            min={1}
            value={value.maxOutputTokens}
            placeholder="4096"
            onChange={(event) => patch({ maxOutputTokens: event.target.value })}
          />
        </Field>
      </div>

      <div className="grid gap-3 sm:grid-cols-3">
        <Field label="Input $/Mtok">
          <Input
            type="number"
            min={0}
            step="0.01"
            value={value.inputPricePerMTok}
            onChange={(event) =>
              patch({ inputPricePerMTok: event.target.value })
            }
          />
        </Field>
        <Field label="Output $/Mtok">
          <Input
            type="number"
            min={0}
            step="0.01"
            value={value.outputPricePerMTok}
            onChange={(event) =>
              patch({ outputPricePerMTok: event.target.value })
            }
          />
        </Field>
        <Field label="Cache read $/Mtok">
          <Input
            type="number"
            min={0}
            step="0.01"
            value={value.inputCacheReadPricePerMTok}
            onChange={(event) =>
              patch({ inputCacheReadPricePerMTok: event.target.value })
            }
          />
        </Field>
      </div>

      <div className="grid gap-3 sm:grid-cols-2">
        <Field label="Max tokens field">
          <select
            className="bg-background h-9 w-full rounded-md border px-2 text-sm"
            value={value.maxTokensField}
            onChange={(event) =>
              patch({
                maxTokensField: event.target
                  .value as ModelFormState["maxTokensField"],
              })
            }
          >
            <option value="max_tokens">max_tokens</option>
            <option value="max_completion_tokens">max_completion_tokens</option>
          </select>
        </Field>
        <Field label="Reasoning effort">
          <select
            className="bg-background h-9 w-full rounded-md border px-2 text-sm"
            value={value.reasoningEffort}
            onChange={(event) =>
              patch({
                reasoningEffort: event.target.value as ReasoningEffort,
              })
            }
          >
            <option value="">provider default</option>
            <option value="none">none</option>
            <option value="minimal">minimal</option>
            <option value="low">low</option>
            <option value="medium">medium</option>
            <option value="high">high</option>
            <option value="max">max</option>
          </select>
        </Field>
      </div>

      <div className="bg-muted/20 flex flex-wrap gap-x-5 gap-y-2 rounded-lg border p-2.5">
        <Checkbox
          label="Enabled"
          checked={value.enabled}
          onChange={(checked) => patch({ enabled: checked })}
        />
        <Checkbox
          label="Curated"
          checked={value.curated}
          onChange={(checked) => patch({ curated: checked })}
        />
        <Checkbox
          label="Recommended"
          checked={value.recommended}
          onChange={(checked) => patch({ recommended: checked })}
        />
        <Checkbox
          label="Tools"
          checked={value.supportsTools}
          onChange={(checked) => patch({ supportsTools: checked })}
        />
        <Checkbox
          label="Vision"
          checked={value.supportsVision}
          onChange={(checked) => patch({ supportsVision: checked })}
        />
        <Checkbox
          label="Reasoning"
          checked={value.supportsReasoning}
          onChange={(checked) => patch({ supportsReasoning: checked })}
        />
      </div>
    </div>
  );
}

export function AdminModels() {
  const queryClient = useQueryClient();
  const [search, setSearch] = useState("");
  const [filter, setFilter] = useState<"all" | "enabled" | "disabled">("all");
  const [addOpen, setAddOpen] = useState(false);
  const [addForm, setAddForm] = useState<ModelFormState>(emptyModelForm);
  const [addError, setAddError] = useState("");
  const [editing, setEditing] = useState<Model | null>(null);
  const [editForm, setEditForm] = useState<ModelFormState>(emptyModelForm);
  const [editError, setEditError] = useState("");

  const modelsQuery = useQuery({
    queryKey: ["admin", "models"],
    queryFn: () => agentApi.listModels(),
    refetchInterval: 30_000,
  });

  const refresh = () => {
    void queryClient.invalidateQueries({ queryKey: ["admin", "models"] });
    void queryClient.invalidateQueries({ queryKey: ["agents", "catalog"] });
  };

  const quickUpdate = useMutation({
    mutationFn: ({
      model,
      patch,
    }: {
      model: Model;
      patch: ModelUpdate;
      message: string;
    }) => agentApi.updateModel(model.id, patch),
    onSuccess: (_model, variables) => {
      toast.success(variables.message);
      refresh();
    },
    onError: (error) => toast.error(errorText(error)),
  });

  const create = useMutation({
    mutationFn: (input: ModelInput) => agentApi.createModel(input),
    onSuccess: (model) => {
      toast.success(`${model.displayName || model.modelKey} added`);
      setAddOpen(false);
      setAddForm({ ...emptyModelForm });
      setAddError("");
      refresh();
    },
    onError: (error) => setAddError(errorText(error)),
  });

  const saveEdit = useMutation({
    mutationFn: ({ id, input }: { id: number; input: ModelUpdate }) =>
      agentApi.updateModel(id, input),
    onSuccess: () => {
      toast.success("Model updated");
      setEditing(null);
      setEditError("");
      refresh();
    },
    onError: (error) => setEditError(errorText(error)),
  });

  const remove = useMutation({
    mutationFn: (model: Model) => agentApi.deleteModel(model.id),
    onSuccess: (_reply, model) => {
      toast.success(`${model.displayName || model.modelKey} deleted`);
      refresh();
    },
    onError: (error, model) => {
      const label = model.displayName || model.modelKey;
      if (error instanceof AppError && error.code === "MODEL_IN_USE") {
        toast.error(
          `Cannot delete ${label}: it is referenced by an agent or published version. Remove those references first.`
        );
        return;
      }
      toast.error(errorText(error));
    },
  });

  const openAdd = () => {
    setAddForm({ ...emptyModelForm });
    setAddError("");
    setAddOpen(true);
  };

  const openEdit = (model: Model) => {
    setEditing(model);
    setEditForm(modelForm(model));
    setEditError("");
  };

  const saveEditModel = () => {
    if (!editing) return;
    saveEdit.mutate({
      id: editing.id,
      input: toModelInput(editForm),
    });
  };

  const confirmDelete = (model: Model) => {
    const label = model.displayName || model.modelKey;
    if (
      !window.confirm(
        `Delete ${label}? It is removed from the catalog and cannot be restored.`
      )
    ) {
      return;
    }
    remove.mutate(model);
  };

  const models = useMemo(
    () => modelsQuery.data?.models ?? [],
    [modelsQuery.data?.models]
  );
  const canManage = modelsQuery.data?.canManage ?? false;
  const filtered = useMemo(() => {
    const query = search.trim().toLowerCase();
    return models.filter((model) => {
      if (filter === "enabled" && !model.enabled) return false;
      if (filter === "disabled" && model.enabled) return false;
      if (!query) return true;
      return (
        model.displayName.toLowerCase().includes(query) ||
        model.modelKey.toLowerCase().includes(query) ||
        model.provider.toLowerCase().includes(query)
      );
    });
  }, [filter, models, search]);
  const canCreate =
    !!addForm.modelKey.trim() &&
    !!addForm.provider.trim() &&
    !!addForm.baseUrl.trim();

  return (
    <div className="space-y-4">
      <div className="bg-card rounded-xl border p-4">
        <div className="flex flex-wrap items-start justify-between gap-3">
          <div>
            <h2 className="text-sm font-semibold">Model catalog</h2>
            <p className="text-muted-foreground mt-1 max-w-2xl text-xs">
              OpenAI-compatible provider endpoints, key references, routing
              compatibility, pricing and which models agents may select.
              Provider secrets stay in the platform environment and are never
              displayed here.
            </p>
          </div>
          {canManage && (
            <Button size="sm" variant="outline" onClick={openAdd}>
              <CirclePlus />
              Add model
            </Button>
          )}
        </div>
        <div className="mt-4 flex flex-col gap-2 sm:flex-row sm:items-center sm:justify-between">
          <div className="flex rounded-lg border p-1">
            {(["all", "enabled", "disabled"] as const).map((key) => (
              <button
                key={key}
                className={cn(
                  "rounded-md px-2.5 py-1 text-xs capitalize transition-colors",
                  filter === key
                    ? "bg-primary text-primary-foreground"
                    : "text-muted-foreground hover:text-foreground"
                )}
                onClick={() => setFilter(key)}
              >
                {key}
              </button>
            ))}
          </div>
          <div className="relative w-full sm:w-64">
            <Search className="text-muted-foreground absolute top-2.5 left-2.5 h-4 w-4" />
            <Input
              className="pl-8"
              placeholder="Search models"
              value={search}
              onChange={(event) => setSearch(event.target.value)}
            />
          </div>
        </div>
      </div>

      {modelsQuery.isError ? (
        <div className="border-destructive/30 bg-destructive/5 text-destructive rounded-xl border p-4 text-sm">
          Failed to load models: {modelsQuery.error.message}
        </div>
      ) : null}

      <div className="bg-card overflow-hidden rounded-xl border">
        <div className="overflow-x-auto">
          <table className="w-full min-w-[1000px] text-left text-sm">
            <thead className="bg-muted/30 text-muted-foreground border-b text-xs">
              <tr>
                <th className="px-4 py-2.5">Model</th>
                <th>Provider</th>
                <th>Capabilities</th>
                <th>Context</th>
                <th>Price / Mtok</th>
                <th>Status</th>
                <th className="pr-4 text-right">Actions</th>
              </tr>
            </thead>
            <tbody>
              {filtered.map((model) => {
                const keyLabel = !model.keyRef
                  ? "no key"
                  : model.keyConfigured
                    ? "key ready"
                    : "missing key";
                return (
                  <tr key={model.id} className="border-b last:border-0">
                    <td className="px-4 py-3">
                      <div className="flex items-center gap-2">
                        <span className="text-base" aria-hidden>
                          {model.icon || "•"}
                        </span>
                        <div className="min-w-0">
                          <p className="truncate text-sm font-medium">
                            {model.displayName || model.modelKey}
                          </p>
                          <p className="text-muted-foreground truncate font-mono text-[10px]">
                            {model.modelKey}
                          </p>
                          {canManage && (
                            <p
                              className="text-muted-foreground/80 truncate font-mono text-[10px]"
                              title="Endpoint routing visible to platform admins"
                            >
                              {model.baseUrl || "no base URL"}
                              {model.keyRef ? ` · env ${model.keyRef}` : ""}
                            </p>
                          )}
                        </div>
                      </div>
                    </td>
                    <td className="text-muted-foreground text-xs">
                      {model.provider || "-"}
                    </td>
                    <td>
                      <div className="flex flex-wrap gap-1">
                        {model.supportsVision && (
                          <Badge variant="secondary" className="text-[9px]">
                            <Eye className="mr-0.5 h-2.5 w-2.5" />
                            vision
                          </Badge>
                        )}
                        {model.supportsTools && (
                          <Badge variant="secondary" className="text-[9px]">
                            tools
                          </Badge>
                        )}
                        {model.supportsReasoning && (
                          <Badge variant="secondary" className="text-[9px]">
                            reasoning
                          </Badge>
                        )}
                        {model.recommended && (
                          <Badge variant="secondary" className="text-[9px]">
                            <Star className="mr-0.5 h-2.5 w-2.5" />
                            recommended
                          </Badge>
                        )}
                      </div>
                    </td>
                    <td className="text-muted-foreground text-xs">
                      {compactNumber(model.contextWindow)}
                    </td>
                    <td className="text-muted-foreground text-xs whitespace-nowrap">
                      ${model.inputPricePerMtok.toFixed(2)} / $
                      {model.outputPricePerMtok.toFixed(2)}
                    </td>
                    <td>
                      <div className="flex flex-wrap gap-1">
                        <Badge
                          variant="secondary"
                          className={cn(
                            "text-[9px]",
                            model.enabled && "bg-success/10 text-success"
                          )}
                        >
                          {model.enabled ? "enabled" : "disabled"}
                        </Badge>
                        <Badge variant="secondary" className="text-[9px]">
                          {model.curated ? "curated" : "uncurated"}
                        </Badge>
                        {canManage && (
                          <Badge
                            variant="secondary"
                            title={
                              !model.keyRef
                                ? "This endpoint is configured without a key reference."
                                : model.keyConfigured
                                  ? "The key reference resolves in the platform environment."
                                  : "The key reference is not set in the platform environment."
                            }
                            className={cn(
                              "text-[9px]",
                              model.keyConfigured
                                ? "bg-success/10 text-success"
                                : model.keyRef
                                  ? "bg-warning/10 text-warning"
                                  : "text-muted-foreground"
                            )}
                          >
                            <KeyRound className="mr-0.5 h-2.5 w-2.5" />
                            {keyLabel}
                          </Badge>
                        )}
                      </div>
                    </td>
                    <td className="pr-4">
                      {canManage ? (
                        <div className="flex flex-wrap justify-end gap-1">
                          <Button
                            size="xs"
                            variant={model.enabled ? "ghost" : "outline"}
                            disabled={quickUpdate.isPending}
                            title={model.enabled ? "Disable" : "Enable"}
                            onClick={() =>
                              quickUpdate.mutate({
                                model,
                                patch: { enabled: !model.enabled },
                                message: model.enabled
                                  ? "Model disabled"
                                  : "Model enabled",
                              })
                            }
                          >
                            {model.enabled ? <PowerOff /> : <Power />}
                            {model.enabled ? "Disable" : "Enable"}
                          </Button>
                          <Button
                            size="xs"
                            variant="ghost"
                            disabled={quickUpdate.isPending}
                            title="Toggle vision capability"
                            onClick={() =>
                              quickUpdate.mutate({
                                model,
                                patch: {
                                  supportsVision: !model.supportsVision,
                                },
                                message: "Vision capability updated",
                              })
                            }
                          >
                            <Eye />
                          </Button>
                          <Button
                            size="xs"
                            variant="ghost"
                            disabled={quickUpdate.isPending}
                            title="Toggle recommended"
                            onClick={() =>
                              quickUpdate.mutate({
                                model,
                                patch: { recommended: !model.recommended },
                                message: "Recommended flag updated",
                              })
                            }
                          >
                            <Sparkles />
                          </Button>
                          <Button
                            size="xs"
                            variant="ghost"
                            title="Edit model"
                            onClick={() => openEdit(model)}
                          >
                            <Pencil />
                          </Button>
                          <Button
                            size="xs"
                            variant="ghost"
                            className="text-destructive hover:text-destructive"
                            disabled={remove.isPending}
                            title="Delete model"
                            onClick={() => confirmDelete(model)}
                          >
                            <Trash2 />
                          </Button>
                        </div>
                      ) : (
                        <span className="text-muted-foreground block text-right text-xs">
                          read only
                        </span>
                      )}
                    </td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
        {modelsQuery.isPending && (
          <div className="flex justify-center p-6">
            <Loader2 className="text-muted-foreground h-4 w-4 animate-spin" />
          </div>
        )}
        {!modelsQuery.isPending && filtered.length === 0 && (
          <p className="text-muted-foreground p-6 text-center text-sm">
            {models.length === 0
              ? canManage
                ? "No models configured yet. Add a provider endpoint to start the catalog."
                : "No models are available yet."
              : "No models match this filter."}
          </p>
        )}
      </div>

      <Dialog
        open={addOpen}
        onOpenChange={(open) => {
          setAddOpen(open);
          if (!open) {
            setAddError("");
          }
        }}
      >
        <DialogContent className="sm:max-w-2xl">
          <DialogHeader>
            <DialogTitle>Add model</DialogTitle>
            <DialogDescription>
              Register an OpenAI-compatible endpoint. Agents only see enabled,
              curated models.
            </DialogDescription>
          </DialogHeader>
          <div className="-mx-1 max-h-[60vh] overflow-y-auto px-1">
            <ModelFields
              value={addForm}
              onChange={setAddForm}
              probe={
                <ProbePanel
                  key={`${addForm.provider}|${addForm.baseUrl}|${addForm.keyRef}`}
                  provider={addForm.provider}
                  baseUrl={addForm.baseUrl}
                  keyRef={addForm.keyRef}
                  onPick={(model) =>
                    setAddForm((current) => ({
                      ...current,
                      modelKey: model.modelKey,
                      displayName: model.modelKey,
                      contextWindow:
                        model.contextWindow > 0
                          ? String(model.contextWindow)
                          : current.contextWindow,
                      maxOutputTokens:
                        model.maxOutputTokens > 0
                          ? String(model.maxOutputTokens)
                          : current.maxOutputTokens,
                      supportsVision: model.supportsVision,
                    }))
                  }
                />
              }
            />
          </div>
          {addError && (
            <p className="bg-destructive/10 text-destructive rounded-md px-3 py-2 text-xs">
              {addError}
            </p>
          )}
          <DialogFooter>
            <Button variant="outline" onClick={() => setAddOpen(false)}>
              Cancel
            </Button>
            <Button
              disabled={!canCreate || create.isPending}
              onClick={() => {
                setAddError("");
                create.mutate(toModelInput(addForm));
              }}
            >
              {create.isPending && <Loader2 className="animate-spin" />}
              Add model
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      <Dialog
        open={!!editing}
        onOpenChange={(open) => {
          if (!open) {
            setEditing(null);
            setEditError("");
          }
        }}
      >
        <DialogContent className="sm:max-w-2xl">
          <DialogHeader>
            <DialogTitle>Edit model</DialogTitle>
            <DialogDescription>
              Update routing, compatibility, pricing and availability for this
              catalog entry.
            </DialogDescription>
          </DialogHeader>
          <div className="-mx-1 max-h-[60vh] overflow-y-auto px-1">
            <ModelFields value={editForm} onChange={setEditForm} />
          </div>
          {editError && (
            <p className="bg-destructive/10 text-destructive rounded-md px-3 py-2 text-xs">
              {editError}
            </p>
          )}
          <DialogFooter>
            <Button variant="outline" onClick={() => setEditing(null)}>
              Cancel
            </Button>
            <Button
              disabled={
                saveEdit.isPending ||
                !editForm.modelKey.trim() ||
                !editForm.provider.trim() ||
                !editForm.baseUrl.trim()
              }
              onClick={saveEditModel}
            >
              {saveEdit.isPending && <Loader2 className="animate-spin" />}
              Save changes
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>
    </div>
  );
}
