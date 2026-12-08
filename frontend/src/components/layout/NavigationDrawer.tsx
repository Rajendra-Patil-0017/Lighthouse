import * as Dialog from "@radix-ui/react-dialog";
import { X } from "lucide-react";
import type { RefObject } from "react";
import { SidebarContent } from "./SidebarContent";

export function NavigationDrawer({
  open,
  onOpenChange,
  triggerRef,
}: {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  triggerRef?: RefObject<HTMLButtonElement | null>;
}) {
  return (
    <Dialog.Root open={open} onOpenChange={onOpenChange}>
      <Dialog.Portal>
        <Dialog.Overlay className="fixed inset-0 z-40 bg-black/45 lg:hidden" />
        <Dialog.Content
          aria-describedby={undefined}
          onCloseAutoFocus={(event) => {
            if (triggerRef?.current) {
              event.preventDefault();
              triggerRef.current.focus();
            }
          }}
          className="fixed inset-y-0 left-0 z-50 flex w-[264px] max-w-[85vw] flex-col border-r border-[var(--border-subtle)] bg-[var(--bg-sidebar)] shadow-lg outline-none lg:hidden"
        >
          <Dialog.Title className="sr-only">Navigation menu</Dialog.Title>
          <div className="flex h-[48px] items-center justify-end border-b border-[var(--border-subtle)] px-2">
            <Dialog.Close asChild>
              <button
                type="button"
                aria-label="Close navigation menu"
                className="lh-transition inline-flex h-11 w-11 items-center justify-center rounded-[6px] text-[var(--text-secondary)] hover:bg-[var(--bg-hover)] hover:text-[var(--text-primary)] cursor-pointer"
              >
                <X className="h-5 w-5" aria-hidden="true" />
              </button>
            </Dialog.Close>
          </div>
          <div className="flex-1 overflow-y-auto">
            <SidebarContent
              collapsed={false}
              showCollapseToggle={false}
              onNavigate={() => {
                onOpenChange(false);
              }}
            />
          </div>
        </Dialog.Content>
      </Dialog.Portal>
    </Dialog.Root>
  );
}
