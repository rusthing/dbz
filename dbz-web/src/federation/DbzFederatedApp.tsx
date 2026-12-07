/**
 * 联邦入口：给 uiam 桌面用的页面级模块。
 *
 * MemoryRouter 把路由关在窗口内部；页面清单复用 App.tsx 的 AppRoutes，标题映射复用
 * AppLayout 的 NAV_ITEMS/HIDDEN_PAGES，主题通过 props 传入。AuthProvider 在这里
 * 单独包一层（独立入口在 main.tsx 里包），两者共用同一套会话上下文。
 */
import { useEffect, useRef } from 'react';
import { App as AntdApp, ConfigProvider } from 'antd';
import { MemoryRouter, useLocation, useNavigate } from 'react-router-dom';
import { AppRoutes } from '../App';
import { AuthProvider } from '../auth/AuthContext';
import { HIDDEN_PAGES, NAV_ITEMS } from '../layouts/AppLayout';
import { antdConfig } from '../lib/theme-config';
import { FederatedOverlayRoot } from '../lib/federated-overlay';
import '../styles/global.css';
import './federation.css';

export interface DbzFederatedProps {
  theme?: 'light' | 'dark';
  initialPath?: string;
  onRoute?: (path: string, title: string) => void;
  /**
   * 宿主拿到的窗口内导航入口。交了就只换页面（保住窗口内的展开状态和草稿），
   * 不交则宿主退回「改 key 重挂」的老办法。
   */
  navRef?: { current: { go: (path: string) => void } | null };
}

function titleOf(pathname: string): string {
  const hit =
    NAV_ITEMS.find((item) => pathname.startsWith(item.path)) ??
    HIDDEN_PAGES.find((item) => pathname.startsWith(item.path));
  return hit ? hit.title : '控制面板';
}

function RouteReporter({ onRoute }: { onRoute?: DbzFederatedProps['onRoute'] }) {
  const { pathname } = useLocation();
  useEffect(() => {
    onRoute?.(pathname, titleOf(pathname));
  }, [pathname, onRoute]);
  return null;
}

/**
 * 把窗口内的 navigate 交给宿主。
 *
 * uiam 标题栏的前进 / 后退优先走这里：只换当前页，窗口里的展开状态、表单草稿都留着。
 * 宿主拿不到这个入口（旧版远端模块，或组件还没挂上）时才退回「改 key 重挂远端组件」。
 * 用 replace 是因为历史由宿主统一记，子应用再 push 一条只会长出一份对不上的栈。
 */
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
  theme = 'light',
  initialPath = '/control-panel',
  onRoute,
  navRef,
}: DbzFederatedProps) {
  const entry = initialPath.startsWith('/') ? initialPath : '/control-panel';
  const config = antdConfig({ dark: theme === 'dark' });
  // Modal / Drawer 挂到这个节点上：遮罩只盖本窗口，而不是整个 uiam 桌面
  const rootRef = useRef<HTMLDivElement>(null);
  return (
    <FederatedOverlayRoot resolve={() => rootRef.current}>
      <div ref={rootRef} className="dbz-federated" data-theme={theme}>
        <ConfigProvider {...config}>
          <AntdApp>
            <MemoryRouter initialEntries={[entry]}>
              <AuthProvider>
                <RouteReporter onRoute={onRoute} />
                <NavBridge navRef={navRef} />
                <AppRoutes />
              </AuthProvider>
            </MemoryRouter>
          </AntdApp>
        </ConfigProvider>
      </div>
    </FederatedOverlayRoot>
  );
}
