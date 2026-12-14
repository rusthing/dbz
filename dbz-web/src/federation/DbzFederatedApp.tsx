import { useEffect, useLayoutEffect, useRef, useState } from "react";
import { MemoryRouter, useLocation, useNavigate } from "react-router-dom";
import { QueryClientProvider } from "@tanstack/react-query";
import { AppRoutes } from "@/App";
import "@/auth/session";
import "@/app-navigation";
import { AuthProvider, useAuth } from "@/auth/AuthContext";
import { useScopedAppMenus } from "@/components/layout/use-shell-apps";
import { ConfirmProvider, ToastProvider, setOverlayPortalHost } from "@/components/ui/overlay";
import { createQueryClient } from "@/lib/query-client";
import { markFederated } from "@/lib/shell";
import { titleOfPath } from "./title";
import "@/styles.css";
import "../styles/global.css";
import "./federation.css";

export interface DbzFederatedProps {
  theme?: "light" | "dark";
  initialPath?: string;
  onRoute?: (path: string, title: string) => void;
  navRef?: { current: { go: (path: string) => void } | null };
}

markFederated();

function RouteReporter({ onRoute }: { onRoute?: DbzFederatedProps["onRoute"] }) {
  const { pathname } = useLocation();
  const { authz } = useAuth();
  const { menus: scopedMenus } = useScopedAppMenus(authz?.menus, authz?.ephemeral === true);
  const title = titleOfPath(pathname, scopedMenus);
  useEffect(() => {
    if (pathname === "/login") return;
    onRoute?.(pathname, title);
  }, [pathname, title, onRoute]);
  return null;
}

function NavBridge({ navRef }: { navRef?: DbzFederatedProps["navRef"] }) {
  const navigate = useNavigate();
  useEffect(() => {
    if (!navRef) return;
    navRef.current = { go: (path: string) => navigate(path, { replace: true }) };
    return () => {
      navRef.current = null;
    };
  }, [navRef, navigate]);
  return null;
}

export default function DbzFederatedApp({
  theme = "light",
  initialPath = "/control-panel",
  onRoute,
  navRef,
}: DbzFederatedProps) {
  const entry = initialPath.startsWith("/") ? initialPath : "/control-panel";
  const rootRef = useRef<HTMLDivElement>(null);
  const [queryClient] = useState(createQueryClient);

  useLayoutEffect(() => {
    setOverlayPortalHost(rootRef.current);
    return () => setOverlayPortalHost(null);
  }, []);

  return (
    <div ref={rootRef} className="dbz-federated" data-theme={theme}>
      <QueryClientProvider client={queryClient}>
        <MemoryRouter initialEntries={[entry]}>
          <AuthProvider>
            <ToastProvider>
              <ConfirmProvider>
                <RouteReporter onRoute={onRoute} />
                <NavBridge navRef={navRef} />
                <AppRoutes />
              </ConfirmProvider>
            </ToastProvider>
          </AuthProvider>
        </MemoryRouter>
      </QueryClientProvider>
    </div>
  );
}
