import { act, fireEvent, render, screen } from "@testing-library/react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { MemoryRouter } from "react-router";
import { afterEach, expect, test, vi } from "vitest";
import SystemCertConfiguration from "components/SystemCertConfiguration";
import {
  fetchSystemCertificateStatus,
  updateSystemCertificate,
} from "api/settings";
import {
  SystemCertificateRenewalResult,
  SystemCertificateStatus,
} from "types/settings";

vi.mock("api/settings", () => ({
  fetchSystemCertificateStatus: vi.fn(),
  updateSystemCertificate: vi.fn(),
}));

afterEach(() => {
  vi.clearAllMocks();
  vi.unstubAllGlobals();
});

const day = 24 * 60 * 60 * 1000;

const status = (
  change: Partial<SystemCertificateStatus>,
): SystemCertificateStatus => ({
  expires_at: new Date(Date.now() + 60 * day).toISOString(),
  acme_configured: true,
  last_check: null,
  ...change,
});

const renderPanel = () => {
  const client = new QueryClient({
    defaultOptions: { queries: { retry: false } },
  });
  render(
    <QueryClientProvider client={client}>
      <MemoryRouter initialEntries={["/ui/settings/certificate"]}>
        <SystemCertConfiguration />
      </MemoryRouter>
    </QueryClientProvider>,
  );
};

test("the status shows the expiry in UTC and no warning far from it", async () => {
  vi.mocked(fetchSystemCertificateStatus).mockResolvedValue(
    status({ expires_at: "2031-05-06T07:08:09Z" }),
  );
  renderPanel();
  expect(
    await screen.findByText("Expires at 2031-05-06 07:08:09 UTC"),
  ).toBeInTheDocument();
  expect(screen.getByText("ACME configured: Yes")).toBeInTheDocument();
  expect(
    screen.queryByText("Certificate expires within 7 days."),
  ).not.toBeInTheDocument();
  expect(
    screen.queryByText("Certificate has expired."),
  ).not.toBeInTheDocument();
  expect(
    screen.getByText(
      "No completed renewal check recorded since this server started.",
    ),
  ).toBeInTheDocument();
});

test("the status warns within 7 days of the expiry", async () => {
  vi.mocked(fetchSystemCertificateStatus).mockResolvedValue(
    status({ expires_at: new Date(Date.now() + 6 * day).toISOString() }),
  );
  renderPanel();
  expect(
    await screen.findByText("Certificate expires within 7 days."),
  ).toBeInTheDocument();
  expect(
    screen.queryByText("Certificate has expired."),
  ).not.toBeInTheDocument();
});

test("the status shows an expired certificate", async () => {
  vi.mocked(fetchSystemCertificateStatus).mockResolvedValue(
    status({ expires_at: new Date(Date.now() - day).toISOString() }),
  );
  renderPanel();
  expect(
    await screen.findByText("Certificate has expired."),
  ).toBeInTheDocument();
  expect(
    screen.queryByText("Certificate expires within 7 days."),
  ).not.toBeInTheDocument();
});

test("an unknown expiry is not shown as healthy", async () => {
  vi.mocked(fetchSystemCertificateStatus).mockResolvedValue(
    status({ expires_at: null, acme_configured: false }),
  );
  renderPanel();
  expect(await screen.findByText("Expiry unknown.")).toBeInTheDocument();
  expect(screen.getByText("ACME configured: No")).toBeInTheDocument();
});

const resultTexts: [SystemCertificateRenewalResult | "future", string][] = [
  ["not_configured", "Last renewal check: ACME was not configured."],
  ["not_due", "Last renewal check: renewal was not due."],
  [
    "blocked_active_migrations",
    "Last renewal check skipped because migrations may have workers that trust the current certificate.",
  ],
  [
    "queue_check_failed",
    "Last renewal check failed while checking the migration queue.",
  ],
  [
    "certificate_update_failed",
    "Last renewal check failed while preparing or obtaining a certificate.",
  ],
  [
    "install_failed",
    "Last renewal check failed before or during certificate installation.",
  ],
  ["renewed", "Last renewal check renewed the server certificate."],
  ["future", "Last renewal check result is unknown."],
];

test.each(resultTexts)(
  "the last check %s has its text",
  async (result, text) => {
    vi.mocked(fetchSystemCertificateStatus).mockResolvedValue(
      status({
        last_check: {
          completed_at: "2030-01-02T03:04:05Z",
          result: result as SystemCertificateRenewalResult,
        },
      }),
    );
    renderPanel();
    expect(await screen.findByText(text)).toBeInTheDocument();
    expect(
      screen.getByText("Completed at 2030-01-02 03:04:05 UTC"),
    ).toBeInTheDocument();
  },
);

test("a failed status read keeps the upload form", async () => {
  vi.mocked(fetchSystemCertificateStatus).mockRejectedValue(
    new Error("Unable to load server certificate status."),
  );
  renderPanel();
  expect(
    await screen.findByText("Unable to load server certificate status."),
  ).toBeInTheDocument();
  expect(screen.getByRole("button", { name: "Submit" })).toBeEnabled();
});

test("an upload reads the status again", async () => {
  vi.mocked(fetchSystemCertificateStatus).mockResolvedValue(status({}));
  vi.mocked(updateSystemCertificate).mockResolvedValue({
    error_code: 0,
  } as Awaited<ReturnType<typeof updateSystemCertificate>>);
  renderPanel();
  await screen.findByText("ACME configured: Yes");
  expect(fetchSystemCertificateStatus).toHaveBeenCalledTimes(1);
  await act(async () => {
    fireEvent.click(screen.getByRole("button", { name: "Submit" }));
  });
  await vi.waitFor(() =>
    expect(fetchSystemCertificateStatus).toHaveBeenCalledTimes(2),
  );
});

test("a failed upload also reads the status again", async () => {
  vi.mocked(fetchSystemCertificateStatus).mockResolvedValue(status({}));
  vi.mocked(updateSystemCertificate).mockRejectedValue(new Error("refused"));
  renderPanel();
  await screen.findByText("ACME configured: Yes");
  expect(fetchSystemCertificateStatus).toHaveBeenCalledTimes(1);
  await act(async () => {
    fireEvent.click(screen.getByRole("button", { name: "Submit" }));
  });
  await vi.waitFor(() =>
    expect(fetchSystemCertificateStatus).toHaveBeenCalledTimes(2),
  );
});

test("an upload during the first read shows the status read after it", async () => {
  let resolveFirst: (value: SystemCertificateStatus) => void = () => {};
  vi.mocked(fetchSystemCertificateStatus)
    .mockImplementationOnce(
      () =>
        new Promise<SystemCertificateStatus>((resolve) => {
          resolveFirst = resolve;
        }),
    )
    .mockResolvedValueOnce(status({ expires_at: "2032-01-01T00:00:00Z" }));
  vi.mocked(updateSystemCertificate).mockResolvedValue({
    error_code: 0,
  } as Awaited<ReturnType<typeof updateSystemCertificate>>);
  renderPanel();
  expect(
    screen.getByText("Loading server certificate status..."),
  ).toBeInTheDocument();
  await act(async () => {
    fireEvent.click(screen.getByRole("button", { name: "Submit" }));
  });
  await vi.waitFor(() =>
    expect(fetchSystemCertificateStatus).toHaveBeenCalledTimes(2),
  );
  await act(async () => {
    resolveFirst(status({ expires_at: "2031-01-01T00:00:00Z" }));
  });
  expect(
    await screen.findByText("Expires at 2032-01-01 00:00:00 UTC"),
  ).toBeInTheDocument();
  expect(
    screen.queryByText("Expires at 2031-01-01 00:00:00 UTC"),
  ).not.toBeInTheDocument();
});

test("the status wrapper refuses an answer that is not OK", async () => {
  const actual =
    await vi.importActual<typeof import("api/settings")>("api/settings");
  vi.stubGlobal(
    "fetch",
    vi.fn().mockResolvedValue({
      ok: false,
      json: () => Promise.resolve({ metadata: status({}), error: "raw" }),
    }),
  );
  await expect(actual.fetchSystemCertificateStatus()).rejects.toThrow(
    "Unable to load server certificate status.",
  );

  const answer = status({ acme_configured: false });
  vi.stubGlobal(
    "fetch",
    vi.fn().mockResolvedValue({
      ok: true,
      json: () => Promise.resolve({ metadata: answer }),
    }),
  );
  await expect(actual.fetchSystemCertificateStatus()).resolves.toEqual(answer);
});
