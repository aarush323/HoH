/**
 * Early Signal — application root.
 * Provider stack: QueryClient → Auth → (authed) LiveStream → Router.
 * The 6 workspaces live under AppShell as lazy chunks; Wave 4 fills them in.
 */

import { Suspense, lazy } from 'react';
import { QueryClientProvider } from '@tanstack/react-query';
import { BrowserRouter, Route, Routes, Link } from 'react-router-dom';
import { queryClient } from './api/hooks';
import { AuthProvider, useAuth } from './auth/AuthContext';
import { RequireAuth } from './auth/guards';
import { LiveStreamProvider } from './realtime/LiveStreamContext';
import { AppShell, ErrorBoundary, EmptyState, SkeletonCard } from './components';
import LoginPage from './auth/LoginPage';

/* ---------- Lazy workspace chunks ---------- */

const LiveOps = lazy(() => import('./pages/LiveOps'));
const Watchlist = lazy(() => import('./pages/Watchlist'));
const Customer360 = lazy(() => import('./pages/Customer360'));
const Approvals = lazy(() => import('./pages/Approvals'));
const VoiceStudio = lazy(() => import('./pages/VoiceStudio'));
const ModelReport = lazy(() => import('./pages/ModelReport'));

function RouteFallback(): React.JSX.Element {
  return (
    <div aria-busy="true">
      <div className="skeleton title" />
      <div className="grid g3" style={{ marginTop: 18 }}>
        <SkeletonCard />
        <SkeletonCard />
        <SkeletonCard />
      </div>
    </div>
  );
}

function NotFound(): React.JSX.Element {
  return (
    <EmptyState
      title="Page not found"
      hint="The workspace you're looking for doesn't exist. Head back to Live Ops."
      action={
        <Link to="/" className="btn">
          Back to Live Ops
        </Link>
      }
    />
  );
}

/** Authenticated layout: live stream is mounted only once authed (never before). */
function AuthedLayout(): React.JSX.Element {
  const { status } = useAuth();
  return (
    <LiveStreamProvider key={status === 'authenticated' ? 'live' : 'off'}>
      <AppShell />
    </LiveStreamProvider>
  );
}

export default function App(): React.JSX.Element {
  return (
    <QueryClientProvider client={queryClient}>
      <AuthProvider>
        <BrowserRouter>
          <ErrorBoundary>
            <Routes>
              <Route path="/login" element={<LoginPage />} />
              <Route
                element={
                  <RequireAuth>
                    <AuthedLayout />
                  </RequireAuth>
                }
              >
                <Route
                  index
                  element={
                    <Suspense fallback={<RouteFallback />}>
                      <LiveOps />
                    </Suspense>
                  }
                />
                <Route
                  path="watchlist"
                  element={
                    <Suspense fallback={<RouteFallback />}>
                      <Watchlist />
                    </Suspense>
                  }
                />
                <Route
                  path="customers/:id"
                  element={
                    <Suspense fallback={<RouteFallback />}>
                      <Customer360 />
                    </Suspense>
                  }
                />
                <Route
                  path="approvals"
                  element={
                    <Suspense fallback={<RouteFallback />}>
                      <Approvals />
                    </Suspense>
                  }
                />
                <Route
                  path="voice/:sessionId"
                  element={
                    <Suspense fallback={<RouteFallback />}>
                      <VoiceStudio />
                    </Suspense>
                  }
                />
                <Route
                  path="models"
                  element={
                    <Suspense fallback={<RouteFallback />}>
                      <ModelReport />
                    </Suspense>
                  }
                />
                <Route path="*" element={<NotFound />} />
              </Route>
            </Routes>
          </ErrorBoundary>
        </BrowserRouter>
      </AuthProvider>
    </QueryClientProvider>
  );
}
