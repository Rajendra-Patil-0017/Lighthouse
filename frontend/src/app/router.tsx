import { Route, Routes } from "react-router";
import { AppShell } from "@/components/layout/AppShell";
import { DatasetsPage } from "@/pages/DatasetsPage";
import { NotFoundPage } from "@/pages/NotFoundPage";
import { OverviewPage } from "@/pages/OverviewPage";
import { PipelinesPage } from "@/pages/PipelinesPage";
import { PlannedModulePage } from "@/pages/PlannedModulePage";
import { QualityPage } from "@/pages/QualityPage";
import { SettingsPage } from "@/pages/SettingsPage";

export function AppRoutes() {
  return (
    <AppShell>
      <Routes>
        <Route path="/" element={<OverviewPage />} />
        <Route path="/datasets" element={<DatasetsPage />} />
        <Route path="/quality" element={<QualityPage />} />
        <Route path="/pipelines" element={<PipelinesPage />} />
        <Route path="/executions" element={<PlannedModulePage moduleKey="executions" />} />
        <Route path="/settings" element={<SettingsPage />} />
        <Route path="*" element={<NotFoundPage />} />
      </Routes>
    </AppShell>
  );
}
