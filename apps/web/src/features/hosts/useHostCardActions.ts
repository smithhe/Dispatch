import { useEffect, useState, type FormEvent } from "react";
import { useMutation } from "@tanstack/react-query";
import { ApiError } from "../../api/client";
import { useWorkspaceApi } from "../../api/workspace";
import type { HostItem, UpdateHostRequest } from "../../types";

export const MAX_HOST_CONCURRENT_RUNS = 64;

export function useHostCardActions(host: HostItem, onMutated: () => void) {
  const api = useWorkspaceApi();
  const [renaming, setRenaming] = useState(false);
  const [nameDraft, setNameDraft] = useState(host.name);
  const [limitDraft, setLimitDraft] = useState(
    host.max_concurrent_runs != null ? String(host.max_concurrent_runs) : "",
  );
  const [confirmUnlink, setConfirmUnlink] = useState(false);
  const [actionError, setActionError] = useState<string | null>(null);

  useEffect(() => {
    setNameDraft(host.name);
  }, [host.name]);

  useEffect(() => {
    setLimitDraft(
      host.max_concurrent_runs != null ? String(host.max_concurrent_runs) : "",
    );
  }, [host.max_concurrent_runs]);

  const renameMutation = useMutation({
    mutationFn: (name: string) => api.updateHost(host.id, { name }),
    onSuccess: () => {
      setRenaming(false);
      setActionError(null);
      onMutated();
    },
    onError: (err) => {
      setActionError(
        err instanceof ApiError ? err.message : "Failed to rename host.",
      );
    },
  });

  const concurrencyMutation = useMutation({
    mutationFn: (body: UpdateHostRequest) => api.updateHost(host.id, body),
    onSuccess: (updated) => {
      setActionError(null);
      setLimitDraft(
        updated.max_concurrent_runs != null
          ? String(updated.max_concurrent_runs)
          : "",
      );
      onMutated();
    },
    onError: (err) => {
      setActionError(
        err instanceof ApiError
          ? err.message
          : "Failed to update concurrency limit.",
      );
    },
  });

  const unlinkMutation = useMutation({
    mutationFn: () => api.unlinkHost(host.id),
    onSuccess: () => {
      setConfirmUnlink(false);
      setActionError(null);
      onMutated();
    },
    onError: (err) => {
      setActionError(
        err instanceof ApiError ? err.message : "Failed to unlink host.",
      );
    },
  });

  function handleRenameSubmit(e: FormEvent) {
    e.preventDefault();
    const trimmed = nameDraft.trim();
    if (!trimmed) {
      setActionError("Host name cannot be empty.");
      return;
    }
    setActionError(null);
    renameMutation.mutate(trimmed);
  }

  function handleConcurrencySubmit(e: FormEvent) {
    e.preventDefault();
    const trimmed = limitDraft.trim();
    if (trimmed === "") {
      setActionError(null);
      concurrencyMutation.mutate({ clear_max_concurrent_runs: true });
      return;
    }
    if (!/^\d+$/.test(trimmed)) {
      setActionError(
        `Max concurrent agents must be a whole number between 1 and ${MAX_HOST_CONCURRENT_RUNS}.`,
      );
      return;
    }
    const parsed = Number.parseInt(trimmed, 10);
    if (
      !Number.isSafeInteger(parsed) ||
      parsed < 1 ||
      parsed > MAX_HOST_CONCURRENT_RUNS
    ) {
      setActionError(
        `Max concurrent agents must be between 1 and ${MAX_HOST_CONCURRENT_RUNS}.`,
      );
      return;
    }
    setActionError(null);
    concurrencyMutation.mutate({ max_concurrent_runs: parsed });
  }

  return {
    renaming,
    setRenaming,
    nameDraft,
    setNameDraft,
    limitDraft,
    setLimitDraft,
    confirmUnlink,
    setConfirmUnlink,
    actionError,
    setActionError,
    renameMutation,
    concurrencyMutation,
    unlinkMutation,
    handleRenameSubmit,
    handleConcurrencySubmit,
  };
}
