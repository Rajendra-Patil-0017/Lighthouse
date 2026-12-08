import { Route, Routes } from "react-router";
import { AppShell } from "@/components/layout/AppShell";
import { NotFoundPage } from "@/pages/NotFoundPage";
import { OverviewPage } from "@/pages/OverviewPage";
import { PlannedModulePage } from "@/pages/PlannedModulePage";
import { SettingsPage } from "@/pages/SettingsPage";

export function AppRoutes() {
  return (
    <AppShell>
      <Routes>
        <Route path="/" element={<OverviewPage />} />
        <Route path="/datasets" element={<PlannedModulePage moduleKey="datasets" />} />
        <Route path="/pipelines" element={<PlannedModulePage moduleKey="pipelines" />} />
        <Route path="/executions" element={<PlannedModulePage moduleKey="executions" />} />
        <Route path="/settings" element={<SettingsPage />} />
        <Route path="*" element={<NotFoundPage />} />
      </Routes>
    </AppShell>
  );
}
