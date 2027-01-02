import { useEffect, useMemo, useRef, useState } from "react";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import { ApiError } from "../../api/client";
import { useWorkspaceApi } from "../../api/workspace";
import type { CreateHostPairingTokenResponse, HostItem } from "../../types";

export interface LinkRemoteHostModalProps {
  existingHostIds: Set<string>;
  hosts: HostItem[];
  onClose: () => void;
  onDetectedNewHost: (hostId: string) => void;
}

export function useHostPairing({
  existingHostIds,
  hosts,
  onClose,
  onDetectedNewHost,
}: LinkRemoteHostModalProps) {
  const api = useWorkspaceApi();
  const queryClient = useQueryClient();

  const [labelDraft, setLabelDraft] = useState("");
  const [pairing, setPairing] = useState<CreateHostPairingTokenResponse | null>(
    null,
  );
  const [pairingError, setPairingError] = useState<string | null>(null);
  const [copiedCmd, setCopiedCmd] = useState(false);
  const [copyError, setCopyError] = useState<string | null>(null);
  const [nowMs, setNowMs] = useState(() => Date.now());
  const copyTimerRef = useRef<number | null>(null);

  const newlyLinkedHost = useMemo(() => {
    if (!pairing) return null;
    return (
      hosts.find(
        (h) =>
          h.kind === "remote" &&
          !existingHostIds.has(h.id) &&
          h.connection_status === "online",
      ) ?? null
    );
  }, [existingHostIds, hosts, pairing]);

  useEffect(() => {
    if (newlyLinkedHost) {
      onDetectedNewHost(newlyLinkedHost.id);
    }
  }, [newlyLinkedHost, onDetectedNewHost]);

  useEffect(() => {
    return () => {
      if (copyTimerRef.current !== null) {
        window.clearTimeout(copyTimerRef.current);
      }
    };
  }, []);

  useEffect(() => {
    function onKeyDown(e: KeyboardEvent) {
      if (e.key === "Escape") {
        e.preventDefault();
        onClose();
      }
    }
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [onClose]);

  const isExpired = useMemo(() => {
    if (!pairing) return false;
    const target = Date.parse(pairing.expires_at);
    return !Number.isNaN(target) && target <= nowMs;
  }, [nowMs, pairing]);

  // Countdown tick + live host detection poll while waiting for the new host to connect.
  useEffect(() => {
    if (!pairing || newlyLinkedHost || isExpired) return;
    const tickId = window.setInterval(() => setNowMs(Date.now()), 1000);
    const pollId = window.setInterval(() => {
      void queryClient.invalidateQueries({ queryKey: ["hosts"] });
    }, 2000);
    return () => {
      window.clearInterval(tickId);
      window.clearInterval(pollId);
    };
  }, [isExpired, newlyLinkedHost, pairing, queryClient]);

  const createTokenMutation = useMutation({
    mutationFn: () =>
      api.createHostPairingToken({
        label: labelDraft.trim() || undefined,
      }),
    onSuccess: (resp) => {
      setPairing(resp);
      setPairingError(null);
      setCopiedCmd(false);
      setCopyError(null);
      setNowMs(Date.now());
    },
    onError: (err) => {
      setPairingError(
        err instanceof ApiError
          ? err.message
          : "Unable to generate pairing token.",
      );
    },
  });

  async function handleCopyCommand() {
    if (!pairing) return;
    setCopyError(null);
    try {
      await navigator.clipboard.writeText(pairing.command);
      setCopiedCmd(true);
      if (copyTimerRef.current !== null) {
        window.clearTimeout(copyTimerRef.current);
      }
      copyTimerRef.current = window.setTimeout(() => setCopiedCmd(false), 1800);
    } catch {
      setCopyError("Clipboard access unavailable — select and copy the command.");
    }
  }

  return {
    labelDraft,
    setLabelDraft,
    pairing,
    pairingError,
    copiedCmd,
    copyError,
    nowMs,
    newlyLinkedHost,
    isExpired,
    createTokenMutation,
    handleCopyCommand,
  };
}
