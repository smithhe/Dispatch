import {
  useEffect,
  useId,
  useMemo,
  useRef,
  useState,
  type FormEvent,
  type KeyboardEvent,
} from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useNavigate } from "@tanstack/react-router";
import { ApiError } from "../api/client";
import { useWorkspaceApi } from "../api/workspace";
import { ModalLayer } from "../components/ModalLayer";
import { SafeMarkdown } from "../components/SafeMarkdown";
import { formatAgentInitials, formatRelativeTime } from "../lib/format";
import { formatAgentRoleLabel } from "../lib/formatRole";
import { formatModelDisplayLabel } from "../lib/modelOptions";
import type {
  CommsMessageItem,
  CommsParticipantItem,
  CommsRoomDetailResponse,
  CommsRoomKind,
  CommsRoomStatus,
  CommsRoomSummary,
  CommsStreamEvent,
} from "../types";

export type CommsRoomBucket = "all" | "needs_input" | "active" | "closed";

export interface AgentCommsSearchParams {
  room?: string;
  status?: CommsRoomBucket;
}

interface LiveCommsToolCall {
  callId: string;
  toolName: string;
  status: "running" | "succeeded" | "failed";
  summary?: string;
}

interface LiveCommsTurnOverlay {
  turnId: string;
  roomId: string;
  targetAgentId: string;
  targetAgentName: string;
  runtimeKind?: string;
  streamingText: string;
  toolCalls: LiveCommsToolCall[];
  startedAt: string;
}

const MAX_MENTIONS = 2;

function asRecord(value: unknown): Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : {};
}

function asString(value: unknown): string | undefined {
  return typeof value === "string" && value.length > 0 ? value : undefined;
}

function asBool(value: unknown): boolean | undefined {
  return typeof value === "boolean" ? value : undefined;
}

function formatRoomKindLabel(kind: CommsRoomKind): string {
  return kind === "cross_team" ? "Cross-Team" : "Intra-Team";
}

function formatRoomStatusLabel(status: CommsRoomStatus): string {
  switch (status) {
    case "active":
      return "Active";
    case "paused":
      return "Paused";
    case "needs_owner_input":
      return "Needs Owner Input";
    case "closed":
      return "Closed";
  }
}

function roomStatusPillClass(status: CommsRoomStatus): string {
  switch (status) {
    case "active":
      return "pill pill-running";
    case "paused":
    case "needs_owner_input":
      return "pill pill-blocked";
    case "closed":
      return "pill";
  }
}

function formatInviteProvenance(participant: CommsParticipantItem): string {
  if (participant.invited_by_owner) {
    return "Owner";
  }
  if (participant.invited_by_agent_name) {
    return `Invited by ${participant.invited_by_agent_name}`;
  }
  return "Participant";
}

function renderHighlightedText(text: string, query: string) {
  const trimmed = query.trim();
  if (!trimmed) return text;
  const escaped = trimmed.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
  const regex = new RegExp(`(${escaped})`, "ig");
  const parts = text.split(regex);
  if (parts.length <= 1) return text;
  const lower = trimmed.toLowerCase();
  return parts.map((part, idx) =>
    part.toLowerCase() === lower ? (
      <mark key={idx} className="chat-hub-search-mark">
        {part}
      </mark>
    ) : (
      part
    ),
  );
}

function isRoomSummaryObject(value: unknown): value is CommsRoomSummary {
  const rec = asRecord(value);
  return (
    typeof rec.id === "string" &&
    typeof rec.title === "string" &&
    typeof rec.status === "string" &&
    Array.isArray(rec.participants)
  );
}

function isCommsMessageObject(value: unknown): value is CommsMessageItem {
  const rec = asRecord(value);
  return (
    typeof rec.id === "string" &&
    typeof rec.room_id === "string" &&
    typeof rec.seq === "number" &&
    typeof rec.content === "string" &&
    typeof rec.sender_kind === "string"
  );
}

function parsePersistedTools(
  toolSummaryJson: unknown,
): { toolName: string; succeeded: boolean; summary?: string }[] {
  const rec = asRecord(toolSummaryJson);
  const rawTools = Array.isArray(rec.tools) ? rec.tools : [];
  const parsed: { toolName: string; succeeded: boolean; summary?: string }[] =
    [];
  for (const entry of rawTools) {
    const item = asRecord(entry);
    const toolName = asString(item.tool_name);
    if (!toolName) continue;
    parsed.push({
      toolName,
      succeeded: asBool(item.succeeded) ?? true,
      summary: asString(item.summary),
    });
  }
  return parsed;
}

export function AgentCommsView({
  initialSearch = {},
}: {
  initialSearch?: AgentCommsSearchParams;
}) {
  const api = useWorkspaceApi();
  const navigate = useNavigate();
  const queryClient = useQueryClient();

  const closedFooterListId = useId();
  const [closedFooterOpen, setClosedFooterOpen] = useState(false);
  const [closedSearchDismissed, setClosedSearchDismissed] = useState(false);

  const [selectedRoomId, setSelectedRoomId] = useState<string | null>(
    initialSearch.room ?? null,
  );
  const [bucket, setBucket] = useState<CommsRoomBucket>(
    initialSearch.status ?? "all",
  );
  const [searchQuery, setSearchQuery] = useState("");

  // Live SSE overlays
  const [liveRoomSnapshots, setLiveRoomSnapshots] = useState<
    Record<string, CommsRoomSummary>
  >({});
  const [liveTurnsByRoom, setLiveTurnsByRoom] = useState<
    Record<string, Record<string, LiveCommsTurnOverlay>>
  >({});

  // Room composer state
  const [draft, setDraft] = useState("");
  const [selectedMentions, setSelectedMentions] = useState<string[]>([]);
  const [actionError, setActionError] = useState<string | null>(null);
  const composerRef = useRef<HTMLTextAreaElement | null>(null);
  const pendingFocusRoomRef = useRef<string | null>(null);

  // + New Room modal state
  const [newRoomOpen, setNewRoomOpen] = useState(false);
  const [newTitle, setNewTitle] = useState("");
  const [newTopic, setNewTopic] = useState("");
  const [newParticipantIds, setNewParticipantIds] = useState<string[]>([]);
  const [newInitialMessage, setNewInitialMessage] = useState("");
  const [newInitialMentions, setNewInitialMentions] = useState<string[]>([]);
  const [newRoomError, setNewRoomError] = useState<string | null>(null);

  // + Invite Agent modal state
  const [inviteOpen, setInviteOpen] = useState(false);
  const [inviteAgentId, setInviteAgentId] = useState("");
  const [inviteError, setInviteError] = useState<string | null>(null);

  // Sync external URL search changes (deep links, back/forward)
  useEffect(() => {
    setSelectedRoomId(initialSearch.room ?? null);
    setBucket(initialSearch.status ?? "all");
  }, [initialSearch.room, initialSearch.status]);

  function syncUrlSearch(overrides: Partial<AgentCommsSearchParams>) {
    const nextRoom =
      "room" in overrides ? overrides.room : (selectedRoomId ?? undefined);
    const nextStatus =
      "status" in overrides
        ? overrides.status
        : bucket === "all"
          ? undefined
          : bucket;
    void navigate({
      to: "/comms",
      search: {
        room: nextRoom || undefined,
        status: nextStatus && nextStatus !== "all" ? nextStatus : undefined,
      },
      replace: true,
    });
  }

  const roomsQuery = useQuery({
    queryKey: ["comms-rooms"],
    queryFn: ({ signal }) => api.listCommsRooms(undefined, signal),
    staleTime: 10_000,
    retry: false,
  });

  const agentsQuery = useQuery({
    queryKey: ["agents-teams"],
    queryFn: ({ signal }) => api.listAgentsAndTeams(undefined, signal),
    staleTime: 15_000,
    retry: false,
  });

  const orgId = roomsQuery.data?.org_id ?? agentsQuery.data?.org_id;
  const allAgents = useMemo(
    () => agentsQuery.data?.agents ?? [],
    [agentsQuery.data?.agents],
  );
  const activeOrgAgents = useMemo(
    () => allAgents.filter((a) => a.status === "active"),
    [allAgents],
  );
  const agentsById = useMemo(
    () => new Map(allAgents.map((a) => [a.id, a])),
    [allAgents],
  );

  // Merge API room list with any newer live SSE room snapshots
  const rooms = useMemo(() => {
    const list = roomsQuery.data?.rooms ?? [];
    const byId = new Map<string, CommsRoomSummary>();
    for (const r of list) {
      byId.set(r.id, r);
    }
    for (const [id, snap] of Object.entries(liveRoomSnapshots)) {
      const existing = byId.get(id);
      if (
        !existing ||
        Date.parse(snap.updated_at) >= Date.parse(existing.updated_at)
      ) {
        byId.set(id, snap);
      }
    }
    return Array.from(byId.values()).sort(
      (a, b) => Date.parse(b.updated_at) - Date.parse(a.updated_at),
    );
  }, [liveRoomSnapshots, roomsQuery.data?.rooms]);

  // Search filtering
  const hasActiveSearch = searchQuery.trim().length > 0;
  const filteredRooms = useMemo(() => {
    const q = searchQuery.trim().toLowerCase();
    if (!q) return rooms;
    return rooms.filter((room) => {
      const haystack = [
        room.title,
        room.topic,
        room.latest_message_preview ?? "",
        room.latest_message_sender ?? "",
        ...room.participants.flatMap((p) => [
          p.agent_name,
          p.agent_role,
          formatAgentRoleLabel(p.agent_role),
          p.team_name,
        ]),
      ]
        .join(" ")
        .toLowerCase();
      return haystack.includes(q);
    });
  }, [rooms, searchQuery]);

  const needsInputRooms = useMemo(
    () =>
      filteredRooms.filter(
        (r) => r.status === "needs_owner_input" || r.status === "paused",
      ),
    [filteredRooms],
  );
  const activeRooms = useMemo(
    () => filteredRooms.filter((r) => r.status === "active"),
    [filteredRooms],
  );
  const closedRooms = useMemo(
    () => filteredRooms.filter((r) => r.status === "closed"),
    [filteredRooms],
  );

  const visibleMainRooms = useMemo(() => {
    switch (bucket) {
      case "needs_input":
        return needsInputRooms;
      case "active":
        return activeRooms;
      case "closed":
        return closedRooms;
      case "all":
        return [...needsInputRooms, ...activeRooms];
    }
  }, [activeRooms, bucket, closedRooms, needsInputRooms]);

  const effectiveRoomId = useMemo(() => {
    if (selectedRoomId && rooms.some((r) => r.id === selectedRoomId)) {
      return selectedRoomId;
    }
    if (selectedRoomId) {
      // Allow deep-linked room id to load directly even before rooms list finishes
      return selectedRoomId;
    }
    return visibleMainRooms[0]?.id ?? closedRooms[0]?.id ?? null;
  }, [closedRooms, rooms, selectedRoomId, visibleMainRooms]);

  const detailQuery = useQuery({
    queryKey: ["comms-room-detail", effectiveRoomId],
    queryFn: ({ signal }) =>
      api.getCommsRoomDetail(effectiveRoomId!, orgId, signal),
    enabled: Boolean(effectiveRoomId),
    staleTime: 5_000,
    retry: false,
  });

  // Reset composer mentions/errors when switching rooms, and honor pending composer auto-focus
  useEffect(() => {
    setSelectedMentions([]);
    setActionError(null);
    setInviteOpen(false);
    setInviteError(null);
  }, [effectiveRoomId]);

  useEffect(() => {
    if (
      pendingFocusRoomRef.current &&
      pendingFocusRoomRef.current === effectiveRoomId &&
      detailQuery.data?.room.id === effectiveRoomId &&
      detailQuery.data.room.status !== "closed"
    ) {
      pendingFocusRoomRef.current = null;
      composerRef.current?.focus();
    }
  }, [detailQuery.data, effectiveRoomId]);

  // Live org-scoped SSE subscription for `/api/v1/comms/events/stream`
  useEffect(() => {
    let sawDisconnect = false;
    let invalidateRoomsTimer: number | null = null;
    const scheduleRoomsRefresh = () => {
      if (invalidateRoomsTimer !== null) return;
      invalidateRoomsTimer = window.setTimeout(() => {
        invalidateRoomsTimer = null;
        void queryClient.invalidateQueries({ queryKey: ["comms-rooms"] });
      }, 250);
    };

    const subscription = api.openCommsEventsStream({
      orgId,
      onStateChange: (state) => {
        if (state === "reconnecting" || state === "error") {
          sawDisconnect = true;
        } else if (state === "open" && sawDisconnect) {
          sawDisconnect = false;
          setLiveTurnsByRoom({});
          scheduleRoomsRefresh();
          void queryClient.invalidateQueries({
            queryKey: ["comms-room-detail"],
          });
        }
      },
      onEvent: (event: CommsStreamEvent) => {
        const payload = asRecord(event.payload_json);
        const roomId = event.room_id;
        const turnId = event.turn_id ?? asString(payload.turn_id);

        switch (event.event_type) {
          case "room_snapshot": {
            const roomSnap = payload.room;
            if (isRoomSummaryObject(roomSnap)) {
              setLiveRoomSnapshots((prev) => ({
                ...prev,
                [roomSnap.id]: roomSnap,
              }));
            }
            break;
          }
          case "turn_started": {
            if (!turnId) break;
            const targetAgentId = asString(payload.target_agent_id) ?? "";
            const targetAgentName =
              asString(payload.target_agent_name) ?? "Agent";
            const runtimeKind = asString(payload.runtime_kind);
            setLiveTurnsByRoom((prev) => {
              const roomTurns = prev[roomId] ?? {};
              const existing = roomTurns[turnId];
              return {
                ...prev,
                [roomId]: {
                  ...roomTurns,
                  [turnId]: {
                    turnId,
                    roomId,
                    targetAgentId:
                      targetAgentId || existing?.targetAgentId || "",
                    targetAgentName:
                      targetAgentName || existing?.targetAgentName || "Agent",
                    runtimeKind: runtimeKind ?? existing?.runtimeKind,
                    streamingText: existing?.streamingText ?? "",
                    toolCalls: existing?.toolCalls ?? [],
                    startedAt: existing?.startedAt ?? event.created_at,
                  },
                },
              };
            });
            scheduleRoomsRefresh();
            void queryClient.invalidateQueries({
              queryKey: ["comms-room-detail", roomId],
            });
            break;
          }
          case "delta_text": {
            if (!turnId) break;
            const delta = asString(payload.delta) ?? "";
            if (!delta) break;
            const targetAgentId = asString(payload.target_agent_id) ?? "";
            setLiveTurnsByRoom((prev) => {
              const roomTurns = prev[roomId] ?? {};
              const existing = roomTurns[turnId];
              return {
                ...prev,
                [roomId]: {
                  ...roomTurns,
                  [turnId]: {
                    turnId,
                    roomId,
                    targetAgentId:
                      existing?.targetAgentId || targetAgentId || "",
                    targetAgentName: existing?.targetAgentName || "Agent",
                    runtimeKind: existing?.runtimeKind,
                    streamingText: (existing?.streamingText ?? "") + delta,
                    toolCalls: existing?.toolCalls ?? [],
                    startedAt: existing?.startedAt ?? event.created_at,
                  },
                },
              };
            });
            break;
          }
          case "tool_call_started": {
            if (!turnId) break;
            const callId =
              asString(payload.call_id) ?? `call_${event.seq ?? Date.now()}`;
            const toolName = asString(payload.tool_name) ?? "tool";
            const summary = asString(payload.summary);
            const targetAgentId = asString(payload.target_agent_id) ?? "";
            setLiveTurnsByRoom((prev) => {
              const roomTurns = prev[roomId] ?? {};
              const existing = roomTurns[turnId];
              const existingCalls = existing?.toolCalls ?? [];
              const nextCalls: LiveCommsToolCall[] = existingCalls.some(
                (c) => c.callId === callId,
              )
                ? existingCalls.map((c) =>
                    c.callId === callId
                      ? { ...c, toolName, status: "running", summary }
                      : c,
                  )
                : [
                    ...existingCalls,
                    { callId, toolName, status: "running", summary },
                  ];
              return {
                ...prev,
                [roomId]: {
                  ...roomTurns,
                  [turnId]: {
                    turnId,
                    roomId,
                    targetAgentId:
                      existing?.targetAgentId || targetAgentId || "",
                    targetAgentName: existing?.targetAgentName || "Agent",
                    runtimeKind: existing?.runtimeKind,
                    streamingText: existing?.streamingText ?? "",
                    toolCalls: nextCalls,
                    startedAt: existing?.startedAt ?? event.created_at,
                  },
                },
              };
            });
            break;
          }
          case "tool_call_completed": {
            if (!turnId) break;
            const callId =
              asString(payload.call_id) ?? `call_${event.seq ?? Date.now()}`;
            const toolName = asString(payload.tool_name) ?? "tool";
            const succeeded = asBool(payload.succeeded) ?? true;
            const summary = asString(payload.summary);
            const targetAgentId = asString(payload.target_agent_id) ?? "";
            setLiveTurnsByRoom((prev) => {
              const roomTurns = prev[roomId] ?? {};
              const existing = roomTurns[turnId];
              const existingCalls = existing?.toolCalls ?? [];
              const status: "succeeded" | "failed" = succeeded
                ? "succeeded"
                : "failed";
              const nextCalls: LiveCommsToolCall[] = existingCalls.some(
                (c) => c.callId === callId,
              )
                ? existingCalls.map((c) =>
                    c.callId === callId
                      ? {
                          ...c,
                          toolName: toolName || c.toolName,
                          status,
                          summary: summary ?? c.summary,
                        }
                      : c,
                  )
                : [...existingCalls, { callId, toolName, status, summary }];
              return {
                ...prev,
                [roomId]: {
                  ...roomTurns,
                  [turnId]: {
                    turnId,
                    roomId,
                    targetAgentId:
                      existing?.targetAgentId || targetAgentId || "",
                    targetAgentName: existing?.targetAgentName || "Agent",
                    runtimeKind: existing?.runtimeKind,
                    streamingText: existing?.streamingText ?? "",
                    toolCalls: nextCalls,
                    startedAt: existing?.startedAt ?? event.created_at,
                  },
                },
              };
            });
            break;
          }
          case "message_posted": {
            const msg = payload.message;
            if (isCommsMessageObject(msg)) {
              queryClient.setQueryData<CommsRoomDetailResponse>(
                ["comms-room-detail", roomId],
                (prev) => {
                  if (!prev) return prev;
                  if (prev.messages.some((m) => m.id === msg.id)) return prev;
                  return {
                    ...prev,
                    messages: [...prev.messages, msg].sort(
                      (a, b) => a.seq - b.seq,
                    ),
                  };
                },
              );
            }
            if (turnId) {
              setLiveTurnsByRoom((prev) => {
                const roomTurns = prev[roomId];
                if (!roomTurns || !(turnId in roomTurns)) return prev;
                const nextRoomTurns = { ...roomTurns };
                delete nextRoomTurns[turnId];
                return { ...prev, [roomId]: nextRoomTurns };
              });
            }
            scheduleRoomsRefresh();
            void queryClient.invalidateQueries({
              queryKey: ["comms-room-detail", roomId],
            });
            break;
          }
          case "turn_completed":
          case "turn_failed":
          case "turn_interrupted": {
            if (turnId) {
              setLiveTurnsByRoom((prev) => {
                const roomTurns = prev[roomId];
                if (!roomTurns || !(turnId in roomTurns)) return prev;
                const nextRoomTurns = { ...roomTurns };
                delete nextRoomTurns[turnId];
                return { ...prev, [roomId]: nextRoomTurns };
              });
            }
            scheduleRoomsRefresh();
            void queryClient.invalidateQueries({
              queryKey: ["comms-room-detail", roomId],
            });
            break;
          }
          case "room_created":
          case "room_paused":
          case "room_continued":
          case "room_resumed":
          case "room_escalated":
          case "room_closed":
          case "participant_invited":
          case "turn_queued": {
            scheduleRoomsRefresh();
            void queryClient.invalidateQueries({
              queryKey: ["comms-room-detail", roomId],
            });
            break;
          }
          default:
            break;
        }
      },
    });

    return () => {
      if (invalidateRoomsTimer !== null) {
        window.clearTimeout(invalidateRoomsTimer);
        invalidateRoomsTimer = null;
      }
      subscription.close();
    };
  }, [api, orgId, queryClient]);

  // Mutations
  const createRoomMutation = useMutation({
    mutationFn: () =>
      api.createCommsRoom({
        org_id: orgId,
        title: newTitle.trim(),
        topic: newTopic.trim() || undefined,
        participant_agent_ids: newParticipantIds,
        initial_message: newInitialMessage.trim() || undefined,
        mentioned_agent_ids:
          newInitialMessage.trim().length > 0 ? newInitialMentions : [],
      }),
    onSuccess: (created) => {
      setNewRoomOpen(false);
      setNewTitle("");
      setNewTopic("");
      setNewParticipantIds([]);
      setNewInitialMessage("");
      setNewInitialMentions([]);
      setNewRoomError(null);
      pendingFocusRoomRef.current = created.room.id;
      setSelectedRoomId(created.room.id);
      if (bucket === "closed") {
        setBucket("all");
      }
      queryClient.setQueryData<CommsRoomDetailResponse>(
        ["comms-room-detail", created.room.id],
        created,
      );
      setLiveRoomSnapshots((prev) => ({
        ...prev,
        [created.room.id]: created.room,
      }));
      syncUrlSearch({ room: created.room.id, status: "all" });
      void queryClient.invalidateQueries({ queryKey: ["comms-rooms"] });
    },
    onError: (err) => {
      setNewRoomError(
        err instanceof ApiError
          ? err.message
          : "Unable to create communication room.",
      );
    },
  });

  const postMessageMutation = useMutation({
    mutationFn: (payload: {
      roomId: string;
      content: string;
      mentioned_agent_ids: string[];
    }) =>
      api.postCommsRoomMessage(
        payload.roomId,
        {
          content: payload.content,
          mentioned_agent_ids: payload.mentioned_agent_ids,
        },
        { orgId },
      ),
    onSuccess: (res, vars) => {
      setDraft("");
      setSelectedMentions([]);
      setActionError(null);
      setLiveRoomSnapshots((prev) => ({ ...prev, [res.room.id]: res.room }));
      queryClient.setQueryData<CommsRoomDetailResponse>(
        ["comms-room-detail", vars.roomId],
        (prev) => {
          if (!prev) return prev;
          const nextMsgs = prev.messages.some((m) => m.id === res.message.id)
            ? prev.messages
            : [...prev.messages, res.message].sort((a, b) => a.seq - b.seq);
          const nextTurns = [...prev.turns];
          for (const t of res.enqueued_turns) {
            if (!nextTurns.some((existing) => existing.id === t.id)) {
              nextTurns.push(t);
            }
          }
          return {
            ...prev,
            room: res.room,
            messages: nextMsgs,
            turns: nextTurns,
          };
        },
      );
      void queryClient.invalidateQueries({ queryKey: ["comms-rooms"] });
      void queryClient.invalidateQueries({
        queryKey: ["comms-room-detail", vars.roomId],
      });
    },
    onError: (err) => {
      setActionError(
        err instanceof ApiError ? err.message : "Unable to send message.",
      );
    },
  });

  const pauseMutation = useMutation({
    mutationFn: (roomId: string) => api.pauseCommsRoom(roomId, { orgId }),
    onSuccess: (res) => {
      setActionError(null);
      setLiveRoomSnapshots((prev) => ({ ...prev, [res.room.id]: res.room }));
      void queryClient.invalidateQueries({ queryKey: ["comms-rooms"] });
      void queryClient.invalidateQueries({
        queryKey: ["comms-room-detail", res.room.id],
      });
    },
    onError: (err) => {
      setActionError(
        err instanceof ApiError ? err.message : "Unable to pause room.",
      );
    },
  });

  const continueMutation = useMutation({
    mutationFn: (roomId: string) => api.continueCommsRoom(roomId, { orgId }),
    onSuccess: (res) => {
      setActionError(null);
      setLiveRoomSnapshots((prev) => ({ ...prev, [res.room.id]: res.room }));
      void queryClient.invalidateQueries({ queryKey: ["comms-rooms"] });
      void queryClient.invalidateQueries({
        queryKey: ["comms-room-detail", res.room.id],
      });
    },
    onError: (err) => {
      setActionError(
        err instanceof ApiError ? err.message : "Unable to resume room.",
      );
    },
  });

  const closeMutation = useMutation({
    mutationFn: (roomId: string) => api.closeCommsRoom(roomId, { orgId }),
    onSuccess: (res) => {
      setActionError(null);
      setLiveRoomSnapshots((prev) => ({ ...prev, [res.room.id]: res.room }));
      void queryClient.invalidateQueries({ queryKey: ["comms-rooms"] });
      void queryClient.invalidateQueries({
        queryKey: ["comms-room-detail", res.room.id],
      });
    },
    onError: (err) => {
      setActionError(
        err instanceof ApiError ? err.message : "Unable to close room.",
      );
    },
  });

  const inviteMutation = useMutation({
    mutationFn: (payload: { roomId: string; agentId: string }) =>
      api.inviteCommsRoomParticipant(
        payload.roomId,
        { agent_id: payload.agentId },
        { orgId },
      ),
    onSuccess: (_participant, vars) => {
      setInviteOpen(false);
      setInviteAgentId("");
      setInviteError(null);
      setActionError(null);
      void queryClient.invalidateQueries({ queryKey: ["comms-rooms"] });
      void queryClient.invalidateQueries({
        queryKey: ["comms-room-detail", vars.roomId],
      });
    },
    onError: (err) => {
      setInviteError(
        err instanceof ApiError ? err.message : "Unable to invite agent.",
      );
    },
  });

  function handleSelectRoom(roomId: string) {
    setSelectedRoomId(roomId);
    syncUrlSearch({ room: roomId });
  }

  function handleBucketChange(next: CommsRoomBucket) {
    setBucket(next);
    syncUrlSearch({ status: next === "all" ? undefined : next });
  }

  function toggleComposerMention(agentId: string) {
    setSelectedMentions((prev) => {
      if (prev.includes(agentId)) {
        return prev.filter((id) => id !== agentId);
      }
      if (prev.length >= MAX_MENTIONS) {
        return prev;
      }
      return [...prev, agentId];
    });
  }

  function handleSendMessage(e?: FormEvent) {
    e?.preventDefault();
    if (!detail || detail.room.status === "closed" || detail.room.status === "paused") {
      return;
    }
    const content = draft.trim();
    if (!content || postMessageMutation.isPending) return;
    postMessageMutation.mutate({
      roomId: detail.room.id,
      content,
      mentioned_agent_ids: selectedMentions,
    });
  }

  function handleComposerKeyDown(e: KeyboardEvent<HTMLTextAreaElement>) {
    if (e.key === "Enter" && !e.shiftKey) {
      e.preventDefault();
      handleSendMessage();
    }
  }

  function openNewRoomModal() {
    setNewTitle("");
    setNewTopic("");
    setNewParticipantIds([]);
    setNewInitialMessage("");
    setNewInitialMentions([]);
    setNewRoomError(null);
    setNewRoomOpen(true);
  }

  function toggleNewParticipant(agentId: string) {
    setNewParticipantIds((prev) => {
      const next = prev.includes(agentId)
        ? prev.filter((id) => id !== agentId)
        : [...prev, agentId];
      setNewInitialMentions((curr) => curr.filter((id) => next.includes(id)));
      return next;
    });
  }

  function toggleNewInitialMention(agentId: string) {
    setNewInitialMentions((prev) => {
      if (prev.includes(agentId)) {
        return prev.filter((id) => id !== agentId);
      }
      if (prev.length >= MAX_MENTIONS) return prev;
      return [...prev, agentId];
    });
  }

  function handleCreateRoomSubmit(e: FormEvent) {
    e.preventDefault();
    if (createRoomMutation.isPending) return;
    if (!newTitle.trim()) {
      setNewRoomError("Room title is required.");
      return;
    }
    if (newParticipantIds.length === 0) {
      setNewRoomError("Select at least one active participant.");
      return;
    }
    setNewRoomError(null);
    createRoomMutation.mutate();
  }

  const detail = detailQuery.data ?? null;
  const activeRoom = detail?.room ?? null;
  const participants = detail?.participants ?? [];
  const participantsById = useMemo(
    () => new Map(participants.map((p) => [p.agent_id, p])),
    [participants],
  );

  const invitableAgents = useMemo(() => {
    const existingIds = new Set(participants.map((p) => p.agent_id));
    return activeOrgAgents.filter((a) => !existingIds.has(a.id));
  }, [activeOrgAgents, participants]);

  const activeLiveTurns = useMemo(() => {
    if (!effectiveRoomId) return [];
    const overlayMap = liveTurnsByRoom[effectiveRoomId] ?? {};
    const overlays = Object.values(overlayMap);
    // Also surface persisted `running` turns from detail if SSE hasn't emitted yet
    const detailTurns = detail?.turns ?? [];
    for (const turn of detailTurns) {
      if (
        turn.status === "running" &&
        !overlays.some((o) => o.turnId === turn.id)
      ) {
        overlays.push({
          turnId: turn.id,
          roomId: turn.room_id,
          targetAgentId: turn.target_agent_id,
          targetAgentName: turn.target_agent_name,
          streamingText: "",
          toolCalls: [],
          startedAt: turn.started_at ?? turn.created_at,
        });
      }
    }
    return overlays;
  }, [detail?.turns, effectiveRoomId, liveTurnsByRoom]);

  const queuedTurns = useMemo(
    () => (detail?.turns ?? []).filter((t) => t.status === "queued"),
    [detail?.turns],
  );

  const isTurnLimitPaused = Boolean(
    activeRoom &&
      activeRoom.status === "paused" &&
      activeRoom.turn_count >= activeRoom.turn_limit,
  );

  const isBusyAction =
    pauseMutation.isPending ||
    continueMutation.isPending ||
    closeMutation.isPending;

  function renderRoomRow(room: CommsRoomSummary) {
    const isSelected = effectiveRoomId === room.id;
    const isNeedsAttention =
      room.status === "needs_owner_input" || room.status === "paused";
    const isClosed = room.status === "closed";
    const hasLiveTurn =
      room.active_turn_count > 0 ||
      Object.keys(liveTurnsByRoom[room.id] ?? {}).length > 0;
    const participantLabel =
      room.participants.length > 0
        ? room.participants.map((p) => p.agent_name).join(", ")
        : "No participants";

    return (
      <div
        key={room.id}
        className={`chat-hub-row${isSelected ? " is-active" : ""}${
          isNeedsAttention ? " is-attention" : ""
        }${isClosed ? " is-archived" : ""}${
          hasActiveSearch ? " is-search-match" : ""
        }`}
      >
        <div className="chat-hub-row-main">
          <button
            type="button"
            className="chat-hub-row-select"
            aria-current={isSelected ? "true" : undefined}
            onClick={() => handleSelectRoom(room.id)}
          >
            <div className="chat-hub-row-line1">
              {hasLiveTurn && !isClosed ? (
                <span
                  className="chat-hub-row-spinner"
                  aria-label="Agent turn running"
                  title="Agent turn running"
                >
                  <svg
                    width="13"
                    height="13"
                    viewBox="0 0 16 16"
                    fill="none"
                    aria-hidden="true"
                  >
                    <circle
                      cx="8"
                      cy="8"
                      r="5.5"
                      stroke="currentColor"
                      strokeOpacity="0.25"
                      strokeWidth="2"
                    />
                    <path
                      d="M13.5 8a5.5 5.5 0 0 0-5.5-5.5"
                      stroke="currentColor"
                      strokeWidth="2"
                      strokeLinecap="round"
                    />
                  </svg>
                </span>
              ) : null}
              <span className="chat-hub-row-title">
                {renderHighlightedText(room.title, searchQuery)}
              </span>
              <span className="chat-hub-row-time">
                {room.turn_count} / {room.turn_limit}
              </span>
            </div>
            <div className="chat-hub-row-line2">
              <span className="chat-hub-row-agent">
                {renderHighlightedText(participantLabel, searchQuery)}
              </span>
              {room.status === "needs_owner_input" ? (
                <span className="chat-hub-row-status is-attention">
                  <span
                    className="chat-hub-row-status-dot"
                    aria-hidden="true"
                  />
                  Needs input
                </span>
              ) : room.status === "paused" ? (
                <span className="chat-hub-row-status is-attention">
                  <span
                    className="chat-hub-row-status-dot"
                    aria-hidden="true"
                  />
                  Paused
                </span>
              ) : room.status === "closed" ? (
                <span className="chat-hub-row-status is-muted">Closed</span>
              ) : (
                <span className="chat-hub-row-status is-muted">
                  {formatRoomKindLabel(room.kind)}
                </span>
              )}
            </div>
          </button>
        </div>
      </div>
    );
  }

  const newRoomTeamCount = useMemo(() => {
    const teamIds = new Set<string>();
    for (const id of newParticipantIds) {
      const a = agentsById.get(id);
      if (a) teamIds.add(a.team_id);
    }
    return teamIds.size;
  }, [agentsById, newParticipantIds]);

  const isClosedDrawerOpen =
    closedFooterOpen || (hasActiveSearch && !closedSearchDismissed);

  return (
    <div className="chat-hub-page comms-page">
      <div className="chat-hub-shell comms-shell">
        {/* Left Rail: Rooms Sidebar */}
        <aside className="chat-hub-sidebar" aria-label="Agent Comms rooms">
          <div className="chat-hub-toolbar-wrap">
            <div className="chat-hub-toolbar">
              <input
                type="search"
                className="field-input inbox-field-control chat-hub-search-input"
                aria-label="Search rooms"
                placeholder="Search rooms..."
                value={searchQuery}
                onChange={(e) => {
                  setSearchQuery(e.target.value);
                  setClosedSearchDismissed(false);
                }}
              />
              <button
                type="button"
                className="chat-hub-icon-btn is-primary comms-new-room-btn"
                aria-label="New Room"
                title="New Room"
                disabled={activeOrgAgents.length === 0}
                onClick={openNewRoomModal}
              >
                <svg
                  width="13"
                  height="13"
                  viewBox="0 0 16 16"
                  fill="none"
                  aria-hidden="true"
                >
                  <path
                    d="M8 3.25v9.5M3.25 8h9.5"
                    stroke="currentColor"
                    strokeWidth="1.6"
                    strokeLinecap="round"
                  />
                </svg>
                <span>New Room</span>
              </button>
            </div>
          </div>

          <div className="chat-hub-list" aria-label="Agent Comms rooms list">
            {roomsQuery.isLoading ? (
              <div className="agent-chat-rail-empty">Loading rooms...</div>
            ) : roomsQuery.isError ? (
              <div className="agent-chat-rail-empty" role="alert">
                {roomsQuery.error instanceof ApiError
                  ? roomsQuery.error.message
                  : "Unable to load Agent Comms rooms."}
              </div>
            ) : bucket === "all" ? (
              needsInputRooms.length === 0 && activeRooms.length === 0 ? (
                <div className="agent-chat-rail-empty">
                  {closedRooms.length > 0
                    ? "No open rooms. Expand Closed below to view past rooms."
                    : hasActiveSearch
                      ? "No rooms match this search."
                      : "No agent rooms yet. Click + New Room to start one."}
                </div>
              ) : (
                <>
                  {needsInputRooms.length > 0 ? (
                    <section
                      className="chat-hub-group"
                      aria-label="Needs Input / Paused"
                    >
                      <div className="chat-hub-group-head">
                        <h2 className="chat-hub-group-label">
                          <span>Needs Input / Paused</span>
                          <span className="chat-hub-group-count">
                            {needsInputRooms.length}
                          </span>
                        </h2>
                        <button
                          type="button"
                          className="chat-hub-focus-btn"
                          aria-label="Focus Needs Input / Paused rooms"
                          onClick={() => handleBucketChange("needs_input")}
                        >
                          Focus
                        </button>
                      </div>
                      {needsInputRooms.map(renderRoomRow)}
                    </section>
                  ) : null}

                  {activeRooms.length > 0 ? (
                    <section className="chat-hub-group" aria-label="Active">
                      <div className="chat-hub-group-head">
                        <h2 className="chat-hub-group-label">
                          <span>Active</span>
                          <span className="chat-hub-group-count">
                            {activeRooms.length}
                          </span>
                        </h2>
                        <button
                          type="button"
                          className="chat-hub-focus-btn"
                          aria-label="Focus Active rooms"
                          onClick={() => handleBucketChange("active")}
                        >
                          Focus
                        </button>
                      </div>
                      {activeRooms.map(renderRoomRow)}
                    </section>
                  ) : null}
                </>
              )
            ) : (
              <section
                className="chat-hub-group"
                aria-label={
                  bucket === "needs_input"
                    ? "Needs Input / Paused"
                    : bucket === "active"
                      ? "Active"
                      : "Closed"
                }
              >
                <div className="chat-hub-group-head is-focused">
                  <h2 className="chat-hub-group-label">
                    <span>
                      {bucket === "needs_input"
                        ? "Needs Input / Paused"
                        : bucket === "active"
                          ? "Active"
                          : "Closed"}
                    </span>
                    <span className="chat-hub-group-count">
                      {visibleMainRooms.length}
                    </span>
                  </h2>
                  <button
                    type="button"
                    className="chat-hub-focus-btn is-active"
                    aria-label="Show all rooms"
                    onClick={() => handleBucketChange("all")}
                  >
                    Show all
                  </button>
                </div>
                {visibleMainRooms.length === 0 ? (
                  <div className="agent-chat-rail-empty">
                    No rooms match this filter.
                  </div>
                ) : (
                  visibleMainRooms.map(renderRoomRow)
                )}
              </section>
            )}
          </div>

          {/* Collapsible Closed footer at bottom */}
          {bucket !== "closed" && closedRooms.length > 0 ? (
            <div
              className={`chat-hub-snoozed-footer chat-hub-archived-footer${
                isClosedDrawerOpen ? " is-open" : ""
              }${hasActiveSearch ? " is-search-active" : ""}`}
              aria-label="Closed rooms"
            >
              <div className="chat-hub-snoozed-head">
                <button
                  type="button"
                  className="chat-hub-snoozed-toggle"
                  aria-expanded={isClosedDrawerOpen}
                  aria-controls={closedFooterListId}
                  onClick={() => {
                    if (hasActiveSearch) {
                      if (isClosedDrawerOpen) {
                        setClosedFooterOpen(false);
                        setClosedSearchDismissed(true);
                      } else {
                        setClosedSearchDismissed(false);
                      }
                    } else {
                      setClosedFooterOpen((open) => !open);
                    }
                  }}
                >
                  <span className="chat-hub-snoozed-toggle-left">
                    <svg
                      className={`chat-hub-snoozed-chevron${
                        isClosedDrawerOpen ? " is-open" : ""
                      }`}
                      width="12"
                      height="12"
                      viewBox="0 0 16 16"
                      fill="none"
                      aria-hidden="true"
                    >
                      <path
                        d="M6 4.25 10.25 8 6 11.75"
                        stroke="currentColor"
                        strokeWidth="1.5"
                        strokeLinecap="round"
                        strokeLinejoin="round"
                      />
                    </svg>
                    <span>Closed</span>
                    <span className="chat-hub-snoozed-count">
                      {closedRooms.length}
                    </span>
                  </span>
                </button>
                <button
                  type="button"
                  className="chat-hub-focus-btn"
                  aria-label="Focus Closed rooms"
                  onClick={() => handleBucketChange("closed")}
                >
                  Focus
                </button>
              </div>
              {isClosedDrawerOpen ? (
                <div
                  id={closedFooterListId}
                  className="chat-hub-snoozed-list"
                >
                  {closedRooms.map(renderRoomRow)}
                </div>
              ) : null}
            </div>
          ) : null}
        </aside>

        {/* Right Pane: Live Multi-Agent Room */}
        <section
          className="chat-hub-main comms-room-pane"
          aria-label="Agent communication room"
        >
          {!effectiveRoomId ? (
            <div className="comms-empty-stage">
              <h2>Agent Comms</h2>
              <p>
                Structured multi-agent rooms for cross-team and intra-team
                coordination. Select a room or start a new one.
              </p>
              <button
                type="button"
                className="btn btn-primary"
                disabled={activeOrgAgents.length === 0}
                onClick={openNewRoomModal}
              >
                + New Room
              </button>
            </div>
          ) : detailQuery.isLoading && !detail ? (
            <div className="comms-empty-stage">
              <p>Loading room transcript...</p>
            </div>
          ) : detailQuery.isError && !detail ? (
            <div className="comms-empty-stage" role="alert">
              <p>
                {detailQuery.error instanceof ApiError
                  ? detailQuery.error.message
                  : "Unable to load communication room."}
              </p>
              <button
                type="button"
                className="btn btn-sm"
                onClick={() => void detailQuery.refetch()}
              >
                Retry
              </button>
            </div>
          ) : activeRoom && detail ? (
            <div className="comms-room-surface">
              {/* Room Header */}
              <header className="comms-room-header">
                <div className="comms-room-header-copy">
                  <div className="comms-room-title-row">
                    <h1 className="comms-room-title">{activeRoom.title}</h1>
                    <span className="pill comms-kind-pill">
                      {formatRoomKindLabel(activeRoom.kind)}
                    </span>
                    <span className={roomStatusPillClass(activeRoom.status)}>
                      {formatRoomStatusLabel(activeRoom.status)}
                    </span>
                    <span className="pill comms-turn-budget-pill">
                      Turn {activeRoom.turn_count} / {activeRoom.turn_limit}
                    </span>
                  </div>
                  {activeRoom.topic ? (
                    <p className="comms-room-topic">{activeRoom.topic}</p>
                  ) : null}
                </div>

                <div className="comms-room-controls">
                  {activeRoom.status === "active" ? (
                    <button
                      type="button"
                      className="btn btn-sm"
                      disabled={isBusyAction}
                      onClick={() => pauseMutation.mutate(activeRoom.id)}
                    >
                      Pause
                    </button>
                  ) : null}
                  {activeRoom.status === "paused" ||
                  activeRoom.status === "needs_owner_input" ? (
                    <button
                      type="button"
                      className="btn btn-sm btn-primary"
                      disabled={isBusyAction}
                      onClick={() => continueMutation.mutate(activeRoom.id)}
                    >
                      {isTurnLimitPaused ? "Continue (+10 turns)" : "Resume"}
                    </button>
                  ) : null}
                  {activeRoom.status !== "closed" ? (
                    <>
                      <button
                        type="button"
                        className="btn btn-sm"
                        disabled={invitableAgents.length === 0}
                        onClick={() => {
                          setInviteAgentId(invitableAgents[0]?.id ?? "");
                          setInviteError(null);
                          setInviteOpen(true);
                        }}
                      >
                        + Invite Agent
                      </button>
                      <button
                        type="button"
                        className="btn btn-sm btn-danger-ghost"
                        disabled={isBusyAction}
                        onClick={() => closeMutation.mutate(activeRoom.id)}
                      >
                        Close Room
                      </button>
                    </>
                  ) : null}
                </div>
              </header>

              {/* Participant Strip */}
              <div
                className="comms-participant-strip"
                aria-label="Room participants"
              >
                {participants.map((p) => {
                  const provenance = formatInviteProvenance(p);
                  return (
                    <div
                      key={p.agent_id}
                      className="comms-participant-chip"
                      title={`${p.agent_name} (${formatAgentRoleLabel(p.agent_role)}, ${p.team_name}) · ${provenance}`}
                    >
                      <span
                        className="comms-participant-avatar"
                        aria-hidden="true"
                      >
                        {formatAgentInitials(p.agent_name)}
                      </span>
                      <div className="comms-participant-meta">
                        <div className="comms-participant-line1">
                          <span className="comms-participant-name">
                            {p.agent_name}
                          </span>
                          <span className="comms-role-badge">
                            {formatAgentRoleLabel(p.agent_role)}
                          </span>
                          <span className="comms-team-badge">
                            {p.team_name}
                            {p.is_team_lead ? " · Lead" : ""}
                          </span>
                        </div>
                        <span className="comms-participant-provenance">
                          {provenance}
                        </span>
                      </div>
                    </div>
                  );
                })}
              </div>

              {/* Pause / Escalation Banner */}
              {activeRoom.status === "paused" ||
              activeRoom.status === "needs_owner_input" ? (
                <div
                  className="comms-pause-banner"
                  role="status"
                  aria-label="Room attention banner"
                >
                  <div className="comms-pause-banner-copy">
                    <strong>
                      {activeRoom.status === "needs_owner_input"
                        ? "Owner input requested"
                        : isTurnLimitPaused
                          ? "Auto-paused at turn limit"
                          : "Room paused"}
                    </strong>
                    <p>
                      {activeRoom.pause_reason ??
                        (activeRoom.status === "needs_owner_input"
                          ? "An agent escalated this discussion for your input."
                          : "Automated agent turns are currently paused.")}
                    </p>
                    {activeRoom.status === "needs_owner_input" ? (
                      <span className="comms-pause-banner-hint">
                        Posting a message below also resumes this room.
                      </span>
                    ) : null}
                  </div>
                  <div className="comms-pause-banner-actions">
                    {activeRoom.escalation_card_id ? (
                      <button
                        type="button"
                        className="btn btn-sm"
                        onClick={() => void navigate({ to: "/inbox" })}
                      >
                        View Decision Card →
                      </button>
                    ) : null}
                    <button
                      type="button"
                      className="btn btn-sm btn-primary"
                      disabled={isBusyAction}
                      onClick={() => continueMutation.mutate(activeRoom.id)}
                    >
                      {isTurnLimitPaused ? "Continue (+10 turns)" : "Resume"}
                    </button>
                    <button
                      type="button"
                      className="btn btn-sm"
                      disabled={isBusyAction}
                      onClick={() => closeMutation.mutate(activeRoom.id)}
                    >
                      Close Room
                    </button>
                  </div>
                </div>
              ) : null}

              {actionError ? (
                <div className="form-error comms-room-error" role="alert">
                  {actionError}
                </div>
              ) : null}

              {/* Live Multi-Agent Transcript */}
              <div
                className="comms-transcript"
                aria-label="Multi-agent transcript"
              >
                {detail.messages.length === 0 &&
                activeLiveTurns.length === 0 ? (
                  <div className="comms-transcript-empty">
                    No messages yet. Post a message below and @mention up to 2
                    participants to kick off the conversation.
                  </div>
                ) : (
                  detail.messages.map((msg) => {
                    const isOwner = msg.sender_kind === "owner";
                    const isSystem = msg.sender_kind === "system";
                    const senderParticipant = msg.sender_agent_id
                      ? participantsById.get(msg.sender_agent_id)
                      : undefined;
                    const senderName = isOwner
                      ? "You"
                      : isSystem
                        ? "System"
                        : (msg.sender_name ??
                          senderParticipant?.agent_name ??
                          "Agent");
                    const mentionedIds = msg.mentioned_agent_ids ?? [];
                    const persistedTools = parsePersistedTools(
                      msg.tool_summary_json,
                    );

                    return (
                      <article
                        key={msg.id}
                        className={`comms-msg-card ${
                          isOwner
                            ? "is-owner"
                            : isSystem
                              ? "is-system"
                              : "is-agent"
                        }`}
                      >
                        <div className="comms-msg-head">
                          <div className="comms-msg-sender">
                            {!isSystem ? (
                              <span
                                className={`comms-msg-avatar${
                                  isOwner ? " is-owner" : ""
                                }`}
                                aria-hidden="true"
                              >
                                {isOwner
                                  ? "YOU"
                                  : formatAgentInitials(senderName)}
                              </span>
                            ) : null}
                            <strong className="comms-msg-name">
                              {senderName}
                            </strong>
                            {isOwner ? (
                              <span className="comms-owner-pill">Owner</span>
                            ) : null}
                            {senderParticipant ? (
                              <>
                                <span className="comms-role-badge">
                                  {formatAgentRoleLabel(
                                    senderParticipant.agent_role,
                                  )}
                                </span>
                                <span className="comms-team-badge">
                                  {senderParticipant.team_name}
                                </span>
                              </>
                            ) : null}
                            {msg.model ? (
                              <span className="ticket-id comms-model-badge">
                                {formatModelDisplayLabel(msg.model)}
                              </span>
                            ) : null}
                          </div>
                          <span className="comms-msg-time">
                            {formatRelativeTime(msg.created_at)}
                          </span>
                        </div>

                        {mentionedIds.length > 0 ? (
                          <div
                            className="comms-mention-row"
                            aria-label="Mentioned agents"
                          >
                            {mentionedIds.map((agentId) => {
                              const target =
                                participantsById.get(agentId) ??
                                agentsById.get(agentId);
                              const label = target
                                ? "agent_name" in target
                                  ? target.agent_name
                                  : target.name
                                : agentId;
                              return (
                                <span
                                  key={agentId}
                                  className="comms-mention-pill"
                                >
                                  @{label}
                                </span>
                              );
                            })}
                          </div>
                        ) : null}

                        {persistedTools.length > 0 ? (
                          <div
                            className="comms-tool-cards"
                            aria-label="Message tool activity"
                          >
                            {persistedTools.map((tool, idx) => (
                              <div
                                key={`${tool.toolName}-${idx}`}
                                className={`comms-tool-card ${
                                  tool.succeeded ? "is-succeeded" : "is-failed"
                                }`}
                              >
                                <span className="comms-tool-name">
                                  {tool.toolName}
                                </span>
                                {tool.summary ? (
                                  <span className="comms-tool-summary">
                                    {tool.summary}
                                  </span>
                                ) : null}
                              </div>
                            ))}
                          </div>
                        ) : null}

                        <div className="comms-msg-body">
                          <SafeMarkdown content={msg.content} />
                        </div>
                      </article>
                    );
                  })
                )}

                {/* Live Streaming Turns */}
                {activeLiveTurns.map((turn) => {
                  const participant = participantsById.get(turn.targetAgentId);
                  const displayName =
                    participant?.agent_name ?? turn.targetAgentName;
                  return (
                    <article
                      key={`live-${turn.turnId}`}
                      className="comms-msg-card is-agent is-streaming"
                      aria-label={`Live response from ${displayName}`}
                    >
                      <div className="comms-msg-head">
                        <div className="comms-msg-sender">
                          <span
                            className="chat-hub-row-spinner"
                            aria-hidden="true"
                          >
                            <svg
                              width="13"
                              height="13"
                              viewBox="0 0 16 16"
                              fill="none"
                            >
                              <circle
                                cx="8"
                                cy="8"
                                r="5.5"
                                stroke="currentColor"
                                strokeOpacity="0.25"
                                strokeWidth="2"
                              />
                              <path
                                d="M13.5 8a5.5 5.5 0 0 0-5.5-5.5"
                                stroke="currentColor"
                                strokeWidth="2"
                                strokeLinecap="round"
                              />
                            </svg>
                          </span>
                          <strong className="comms-msg-name">
                            {displayName}
                          </strong>
                          {participant ? (
                            <>
                              <span className="comms-role-badge">
                                {formatAgentRoleLabel(participant.agent_role)}
                              </span>
                              <span className="comms-team-badge">
                                {participant.team_name}
                              </span>
                            </>
                          ) : null}
                          <span className="pill pill-running">Responding…</span>
                        </div>
                      </div>

                      {turn.toolCalls.length > 0 ? (
                        <div
                          className="comms-tool-cards"
                          aria-label="Live tool activity"
                        >
                          {turn.toolCalls.map((tool) => (
                            <div
                              key={tool.callId}
                              className={`comms-tool-card is-${tool.status}`}
                            >
                              <span className="comms-tool-name">
                                {tool.toolName}
                              </span>
                              <span className="comms-tool-state">
                                {tool.status === "running"
                                  ? "Running"
                                  : tool.status === "succeeded"
                                    ? "Done"
                                    : "Failed"}
                              </span>
                              {tool.summary ? (
                                <span className="comms-tool-summary">
                                  {tool.summary}
                                </span>
                              ) : null}
                            </div>
                          ))}
                        </div>
                      ) : null}

                      <div className="comms-msg-body">
                        {turn.streamingText ? (
                          <SafeMarkdown content={turn.streamingText} />
                        ) : (
                          <p className="comms-streaming-placeholder">
                            Thinking…
                          </p>
                        )}
                      </div>
                    </article>
                  );
                })}

                {queuedTurns.length > 0 ? (
                  <div
                    className="comms-queued-strip"
                    aria-label="Queued agent turns"
                  >
                    <span>Queued next:</span>
                    {queuedTurns.map((t) => (
                      <span key={t.id} className="comms-mention-pill">
                        @{t.target_agent_name}
                      </span>
                    ))}
                  </div>
                ) : null}
              </div>

              {/* Optional Human Chime-In Composer */}
              {activeRoom.status !== "closed" ? (
                <form
                  className="comms-composer"
                  onSubmit={handleSendMessage}
                  aria-label="Chime in to room"
                >
                  <div className="comms-composer-mentions">
                    <span className="comms-composer-mentions-label">
                      @mention ({selectedMentions.length}/{MAX_MENTIONS} max):
                    </span>
                    <div className="comms-composer-mention-chips">
                      {participants
                        .filter((p) => p.status === "active")
                        .map((p) => {
                          const isSelected = selectedMentions.includes(
                            p.agent_id,
                          );
                          const isAtCap =
                            !isSelected &&
                            selectedMentions.length >= MAX_MENTIONS;
                          return (
                            <button
                              key={p.agent_id}
                              type="button"
                              className={`comms-mention-chip-btn${
                                isSelected ? " is-selected" : ""
                              }`}
                              aria-pressed={isSelected}
                              disabled={isAtCap}
                              onClick={() => toggleComposerMention(p.agent_id)}
                            >
                              @{p.agent_name}
                            </button>
                          );
                        })}
                    </div>
                    {selectedMentions.length >= MAX_MENTIONS ? (
                      <span className="comms-mention-limit-hint">
                        Maximum 2 mentions per message
                      </span>
                    ) : null}
                  </div>

                  {activeRoom.status === "paused" ? (
                    <div className="comms-composer-paused-note">
                      Room is paused — click{" "}
                      {isTurnLimitPaused ? "Continue (+10 turns)" : "Resume"}{" "}
                      above before posting a message.
                    </div>
                  ) : null}

                  <div className="comms-composer-row">
                    <textarea
                      ref={composerRef}
                      className="field-input comms-composer-input"
                      rows={2}
                      aria-label="Room message"
                      placeholder="Message room or @mention an agent..."
                      disabled={
                        activeRoom.status === "paused" ||
                        postMessageMutation.isPending
                      }
                      value={draft}
                      onChange={(e) => setDraft(e.target.value)}
                      onKeyDown={handleComposerKeyDown}
                    />
                    <button
                      type="submit"
                      className="btn btn-primary comms-composer-send"
                      disabled={
                        activeRoom.status === "paused" ||
                        postMessageMutation.isPending ||
                        draft.trim().length === 0
                      }
                    >
                      {postMessageMutation.isPending ? "Sending…" : "Send"}
                    </button>
                  </div>
                </form>
              ) : (
                <div className="comms-closed-footer-note">
                  This room is closed. Transcript is read-only.
                </div>
              )}
            </div>
          ) : null}
        </section>
      </div>

      {/* + New Room Modal */}
      {newRoomOpen ? (
        <ModalLayer
          labelledBy="new-comms-room-title"
          onDismiss={() => setNewRoomOpen(false)}
        >
          <form
            className="modal-dialog modal-dialog-wide"
            onSubmit={handleCreateRoomSubmit}
          >
            <div className="modal-head">
              <h2 id="new-comms-room-title" className="modal-title">
                New Agent Comms Room
              </h2>
              <button
                type="button"
                className="btn btn-sm btn-ghost"
                onClick={() => setNewRoomOpen(false)}
              >
                Close
              </button>
            </div>

            <div className="modal-body">
              <div className="form-field">
                <label htmlFor="comms-new-title">Room Title</label>
                <input
                  id="comms-new-title"
                  className="field-input inbox-field-control"
                  placeholder="e.g. API Schema Rollout Sync"
                  value={newTitle}
                  onChange={(e) => setNewTitle(e.target.value)}
                  required
                />
              </div>

              <div className="form-field">
                <label htmlFor="comms-new-topic">Topic / Goal (optional)</label>
                <input
                  id="comms-new-topic"
                  className="field-input inbox-field-control"
                  placeholder="What should the agents align on?"
                  value={newTopic}
                  onChange={(e) => setNewTopic(e.target.value)}
                />
              </div>

              <div className="form-field">
                <div className="roster-label-row">
                  <label>Participants ({newParticipantIds.length} selected)</label>
                  {newParticipantIds.length > 0 ? (
                    <span className="pill">
                      {newRoomTeamCount > 1 ? "Cross-Team" : "Intra-Team"}
                    </span>
                  ) : null}
                </div>
                <div
                  className="comms-picker-grid"
                  role="group"
                  aria-label="Select room participants"
                >
                  {activeOrgAgents.map((agent) => {
                    const checked = newParticipantIds.includes(agent.id);
                    return (
                      <label
                        key={agent.id}
                        className={`comms-picker-option${
                          checked ? " is-selected" : ""
                        }`}
                      >
                        <input
                          type="checkbox"
                          checked={checked}
                          onChange={() => toggleNewParticipant(agent.id)}
                        />
                        <span className="comms-picker-copy">
                          <span className="comms-picker-name">
                            {agent.name}
                          </span>
                          <span className="comms-picker-meta">
                            {formatAgentRoleLabel(agent.role)} ·{" "}
                            {agent.team_name}
                          </span>
                        </span>
                      </label>
                    );
                  })}
                </div>
              </div>

              <div className="form-field">
                <label htmlFor="comms-new-initial-msg">
                  Opening Message (optional)
                </label>
                <textarea
                  id="comms-new-initial-msg"
                  className="field-input inbox-field-control"
                  rows={2}
                  placeholder="Kick off the discussion..."
                  value={newInitialMessage}
                  onChange={(e) => setNewInitialMessage(e.target.value)}
                />
              </div>

              {newInitialMessage.trim().length > 0 &&
              newParticipantIds.length > 0 ? (
                <div className="form-field">
                  <label>
                    Initial @mentions ({newInitialMentions.length}/
                    {MAX_MENTIONS} max)
                  </label>
                  <div className="comms-composer-mention-chips">
                    {newParticipantIds.map((agentId) => {
                      const agent = agentsById.get(agentId);
                      if (!agent) return null;
                      const selected = newInitialMentions.includes(agentId);
                      const disabled =
                        !selected &&
                        newInitialMentions.length >= MAX_MENTIONS;
                      return (
                        <button
                          key={agentId}
                          type="button"
                          className={`comms-mention-chip-btn${
                            selected ? " is-selected" : ""
                          }`}
                          aria-pressed={selected}
                          disabled={disabled}
                          onClick={() => toggleNewInitialMention(agentId)}
                        >
                          @{agent.name}
                        </button>
                      );
                    })}
                  </div>
                </div>
              ) : null}

              {newRoomError ? (
                <div className="form-error" role="alert">
                  {newRoomError}
                </div>
              ) : null}
            </div>

            <div className="modal-footer">
              <button
                type="button"
                className="inbox-btn"
                onClick={() => setNewRoomOpen(false)}
              >
                Cancel
              </button>
              <button
                type="submit"
                className="inbox-btn inbox-btn-primary"
                disabled={createRoomMutation.isPending}
              >
                {createRoomMutation.isPending ? "Creating…" : "Create Room"}
              </button>
            </div>
          </form>
        </ModalLayer>
      ) : null}

      {/* + Invite Agent Modal */}
      {inviteOpen && activeRoom ? (
        <ModalLayer
          labelledBy="invite-comms-participant-title"
          onDismiss={() => setInviteOpen(false)}
        >
          <form
            className="modal-dialog"
            onSubmit={(e) => {
              e.preventDefault();
              if (!inviteAgentId || inviteMutation.isPending) return;
              inviteMutation.mutate({
                roomId: activeRoom.id,
                agentId: inviteAgentId,
              });
            }}
          >
            <div className="modal-head">
              <h2
                id="invite-comms-participant-title"
                className="modal-title"
              >
                Invite Agent to Room
              </h2>
              <button
                type="button"
                className="btn btn-sm btn-ghost"
                onClick={() => setInviteOpen(false)}
              >
                Close
              </button>
            </div>
            <div className="modal-body">
              <div className="form-field">
                <label htmlFor="comms-invite-select">Active Agent</label>
                <select
                  id="comms-invite-select"
                  className="field-select inbox-field-control"
                  value={inviteAgentId}
                  onChange={(e) => setInviteAgentId(e.target.value)}
                >
                  {invitableAgents.map((a) => (
                    <option key={a.id} value={a.id}>
                      {a.name} — {formatAgentRoleLabel(a.role)} ({a.team_name})
                    </option>
                  ))}
                </select>
              </div>
              {inviteError ? (
                <div className="form-error" role="alert">
                  {inviteError}
                </div>
              ) : null}
            </div>
            <div className="modal-footer">
              <button
                type="button"
                className="inbox-btn"
                onClick={() => setInviteOpen(false)}
              >
                Cancel
              </button>
              <button
                type="submit"
                className="inbox-btn inbox-btn-primary"
                disabled={!inviteAgentId || inviteMutation.isPending}
              >
                {inviteMutation.isPending ? "Inviting…" : "Invite Agent"}
              </button>
            </div>
          </form>
        </ModalLayer>
      ) : null}
    </div>
  );
}
