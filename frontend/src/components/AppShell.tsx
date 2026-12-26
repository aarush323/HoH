/**
 * AppShell — persistent application chrome: topbar, mobile drawer, content outlet.
 */

import { useState } from 'react';
import { Outlet } from 'react-router-dom';
import { TopNav } from './TopNav';
import { MobileDrawer } from './MobileDrawer';

export function AppShell(): React.JSX.Element {
  const [drawerOpen, setDrawerOpen] = useState(false);

  return (
    <div className="shell">
      <TopNav onOpenDrawer={() => setDrawerOpen(true)} />
      <MobileDrawer open={drawerOpen} onClose={() => setDrawerOpen(false)} />
      <main className="container" id="main">
        <Outlet />
      </main>
    </div>
  );
}
