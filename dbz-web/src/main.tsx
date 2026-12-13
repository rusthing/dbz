import { StrictMode, useEffect } from "react";
import ReactDOM from "react-dom/client";
import { BrowserRouter, HashRouter } from "react-router-dom";
import { QueryClientProvider } from "@tanstack/react-query";
import App from "./App";
import "@/auth/session";
import "@/app-navigation";
import { AuthProvider } from "@/auth/AuthContext";
import { ConfirmProvider, ToastProvider, setOverlayPortalHost } from "@/components/ui/overlay";
import { createQueryClient } from "@/lib/query-client";
import { initEmbed, useEmbedTheme } from "@/lib/embed-bridge";
import "./styles.css";
import "./styles/global.css";

const container = document.getElementById("root");
if (!container) throw new Error("找不到挂载节点 #root");
const rootElement: HTMLElement = container;
rootElement.classList.add("dbz-federated");

const basename = import.meta.env.BASE_URL.replace(/\/+$/, "") || "/";
const useHashRouter = import.meta.env.VITE_ROUTER === "hash";
const queryClient = createQueryClient();

function Root() {
  const theme = useEmbedTheme();
  useEffect(() => {
    rootElement.dataset.theme = theme;
    setOverlayPortalHost(rootElement);
    return () => setOverlayPortalHost(null);
  }, [theme]);

  const tree = (
    <AuthProvider>
      <ToastProvider>
        <ConfirmProvider><App /></ConfirmProvider>
      </ToastProvider>
    </AuthProvider>
  );
  const router = useHashRouter ? <HashRouter>{tree}</HashRouter> : <BrowserRouter basename={basename}>{tree}</BrowserRouter>;

  return (
    <StrictMode>
      <QueryClientProvider client={queryClient}>{router}</QueryClientProvider>
    </StrictMode>
  );
}

initEmbed("dbz");
ReactDOM.createRoot(container).render(<Root />);
