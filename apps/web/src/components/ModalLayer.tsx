import { useLayoutEffect, useRef, type ReactNode } from "react";

export function ModalLayer({
  labelledBy,
  describedBy,
  onDismiss,
  children,
}: {
  labelledBy: string;
  describedBy?: string;
  onDismiss: () => void;
  children: ReactNode;
}) {
  const ref = useRef<HTMLDialogElement>(null);
  const pointerDownOnBackdropRef = useRef(false);
  const escapeDismissGuardRef = useRef(false);
  const escapeResetTimerRef = useRef<number | null>(null);

  useLayoutEffect(() => {
    const dialog = ref.current!;
    dialog.showModal();
    if (!dialog.contains(document.activeElement)) {
      dialog.focus();
    }
    return () => {
      if (escapeResetTimerRef.current !== null) {
        window.clearTimeout(escapeResetTimerRef.current);
        escapeResetTimerRef.current = null;
      }
      dialog.close();
    };
  }, []);

  function dismissFromEscape() {
    if (escapeDismissGuardRef.current) return;
    escapeDismissGuardRef.current = true;
    if (escapeResetTimerRef.current !== null) {
      window.clearTimeout(escapeResetTimerRef.current);
    }
    escapeResetTimerRef.current = window.setTimeout(() => {
      escapeDismissGuardRef.current = false;
      escapeResetTimerRef.current = null;
    }, 0);
    onDismiss();
  }

  return (
    <dialog
      ref={ref}
      tabIndex={-1}
      className="modal-backdrop modal-layer"
      role="dialog"
      aria-modal="true"
      aria-labelledby={labelledBy}
      aria-describedby={describedBy}
      onCancel={(event) => {
        event.preventDefault();
        event.stopPropagation();
        dismissFromEscape();
      }}
      onKeyDown={(event) => {
        if (event.key === "Escape" && !event.defaultPrevented) {
          event.preventDefault();
          event.stopPropagation();
          dismissFromEscape();
        }
      }}
      onPointerDown={(event) => {
        pointerDownOnBackdropRef.current = event.target === event.currentTarget;
      }}
      onMouseDown={(event) => {
        pointerDownOnBackdropRef.current = event.target === event.currentTarget;
      }}
      onClick={(event) => {
        const startedOnBackdrop = pointerDownOnBackdropRef.current;
        pointerDownOnBackdropRef.current = false;
        if (startedOnBackdrop && event.target === event.currentTarget) {
          onDismiss();
        }
      }}
    >
      {children}
    </dialog>
  );
}
