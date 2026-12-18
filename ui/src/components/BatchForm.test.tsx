import { MemoryRouter } from "react-router";
import { act, fireEvent, render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { useQuery } from "@tanstack/react-query";
import { expect, test, vi } from "vitest";
import { FormikProps, useFormik } from "formik";
import BatchForm from "components/BatchForm";
import { Batch, BatchFormValues } from "types/batch";
import { existingSnapshotsWarning } from "util/batch";

// Mock useQuery
vi.mock("@tanstack/react-query", async () => {
  return {
    useQuery: vi.fn(),
  };
});

vi.mock("api/instances", () => ({
  fetchInstances: vi.fn().mockResolvedValue([]),
}));

vi.mock("formik", async (importOriginal) => {
  const actual = await importOriginal<typeof import("formik")>();
  return { ...actual, useFormik: vi.fn(actual.useFormik) };
});

test("renders and submit BatchForm", async () => {
  (useQuery as ReturnType<typeof vi.fn>).mockReturnValue({
    data: [{ name: "t1" }],
    isLoading: false,
  });
  const handleSubmit = vi.fn();

  render(
    <MemoryRouter>
      <BatchForm onSubmit={handleSubmit} />
    </MemoryRouter>,
  );

  expect(
    screen.queryByRole("combobox", { name: "Incus agent configuration" }),
  ).toBeNull();

  // Find the legend by its text
  const placementLegend = screen.getByText(/Placement/i);

  // Simulate a user clicking the legend
  await userEvent.click(placementLegend);

  const nameInput = screen.getByLabelText("Name *");
  const targetSelect = screen.getByLabelText("Default target *");
  const expressionInput = screen.getByLabelText("Filter expression *");
  const submitButton = screen.getByText("Submit");

  await userEvent.type(nameInput, "Batch1");
  await userEvent.selectOptions(targetSelect, "t1");
  await userEvent.type(expressionInput, "false");

  await act(async () => {
    await fireEvent.click(submitButton);
  });

  // Check if onSubmit was called with correct data
  expect(handleSubmit).toHaveBeenCalledTimes(1);
  expect(handleSubmit).toHaveBeenCalledWith({
    name: "Batch1",
    include_expression: "false",
    status: "",
    status_message: "",
    migration_windows: [],
    constraints: [],
    config: {
      incus_agent: null,
      background_sync_interval: "10m",
      final_background_sync_limit: "10m",
      allow_full_copy_at_finalize: false,
      post_migration_retries: 5,
      rerun_scriptlets: false,
      placement_scriptlet: "",
      instance_restriction_overrides: {
        allow_existing_snapshots: false,
        allow_no_background_import: false,
        allow_no_ipv4: false,
        allow_unknown_os: false,
      },
    },
    defaults: {
      migration_network: [],
      placement: {
        storage_pool: "default",
        target: "t1",
        target_project: "default",
      },
      force_conflict_resolution: false,
      sync_limit: 0,
    },
  });
});

test("shows and saves agent features inside the collapsible settings section", async () => {
  vi.mocked(useQuery).mockReturnValue({
    data: [{ name: "t1" }],
    isLoading: false,
  } as ReturnType<typeof useQuery>);
  const batch: Batch = {
    name: "Batch1",
    include_expression: "false",
    status: "Defined",
    status_message: "",
    start_date: "",
    migration_windows: [],
    constraints: [],
    config: {
      incus_agent: { features: { exec: false, state: true } },
      post_migration_retries: 5,
      placement_scriptlet: "",
      rerun_scriptlets: false,
      background_sync_interval: "10m",
      final_background_sync_limit: "10m",
      instance_restriction_overrides: {
        allow_existing_snapshots: false,
        allow_no_background_import: false,
        allow_no_ipv4: false,
        allow_unknown_os: false,
      },
    },
    defaults: {
      migration_network: [],
      placement: {
        storage_pool: "default",
        target: "t1",
        target_project: "default",
      },
      force_conflict_resolution: false,
      sync_limit: 0,
    },
  };
  const onSubmit = vi.fn();
  render(
    <MemoryRouter>
      <BatchForm batch={batch} onSubmit={onSubmit} />
    </MemoryRouter>,
  );
  expect(
    screen.queryByRole("combobox", { name: "Incus agent configuration" }),
  ).toBeNull();
  await userEvent.click(screen.getByText(/^Settings/));
  expect(
    screen.getByRole("combobox", { name: "Incus agent configuration" }),
  ).toBeVisible();
  expect(screen.getByRole("checkbox", { name: "state" })).toBeChecked();
  expect(screen.getByRole("checkbox", { name: "exec" })).not.toBeChecked();
  await userEvent.click(screen.getByRole("checkbox", { name: "exec" }));
  await userEvent.click(screen.getByText(/^Settings/));
  expect(
    screen.queryByRole("combobox", { name: "Incus agent configuration" }),
  ).toBeNull();
  await userEvent.click(screen.getByRole("button", { name: "Submit" }));
  expect(onSubmit).toHaveBeenCalledTimes(1);
  expect(onSubmit.mock.calls[0][0].config.incus_agent.features).toEqual({
    exec: true,
    files: false,
    guestapi: false,
    metrics: false,
    mounts: false,
    "port-forward": false,
    state: true,
  });
});

function writableBatch(): BatchFormValues {
  const extra = { unshown: "keep" };
  const windowFor = (day: number) => ({
    name: `window-${day}`,
    start: new Date(2030, 0, day, 10).toISOString(),
    end: new Date(2030, 0, day, 12).toISOString(),
    lockout: new Date(2030, 0, day, 9).toISOString(),
    config: { capacity: day, unshown: day + 10 },
  });

  return {
    name: "Batch1",
    status: "Defined",
    status_message: "Ready",
    include_expression: "true",
    migration_windows: [windowFor(1), windowFor(2), windowFor(3)],
    constraints: [{ name: "c1" }, { name: "c2" }] as Batch["constraints"],
    config: {
      ...extra,
      incus_agent: { features: { exec: true, state: false } },
      post_migration_retries: 7,
      placement_scriptlet: "place",
      rerun_scriptlets: true,
      background_sync_interval: "12m",
      final_background_sync_limit: "8m",
      allow_full_copy_at_finalize: true,
      precutover_topup: "bounded",
      precutover_topup_max_passes: 3,
      precutover_topup_converged_bytes: 4294967296,
      instance_restriction_overrides: {
        ...extra,
        allow_unknown_os: true,
        allow_no_ipv4: true,
        allow_no_background_import: true,
        allow_existing_snapshots: true,
      },
    } satisfies Required<Batch["config"]>,
    defaults: {
      ...extra,
      placement: {
        ...extra,
        storage_pool: "pool1",
        target: "t1",
        target_project: "project1",
      },
      migration_network: [
        { target: "t1", target_project: "p1" },
        { target: "t1", target_project: "p2" },
      ] as Batch["defaults"]["migration_network"],
      force_conflict_resolution: true,
      sync_limit: 4,
    },
  } satisfies Required<BatchFormValues>;
}

function renderBatch(values: BatchFormValues) {
  vi.mocked(useQuery).mockReturnValue({
    data: [{ name: "t1" }],
    isLoading: false,
  } as ReturnType<typeof useQuery>);
  const onSubmit = vi.fn();
  const batch: Batch = { ...values, start_date: "" };
  render(
    <MemoryRouter>
      <BatchForm batch={batch} onSubmit={onSubmit} />
    </MemoryRouter>,
  );
  return onSubmit;
}

const submitBatch = () =>
  userEvent.click(screen.getByRole("button", { name: "Submit" }));

test.each([
  "unchanged save",
  "unrelated edit",
  "explicit clear",
  "window delete and reorder",
  "empty pool-project normalisation",
])("preserves writable state across edits (%s)", async (edit) => {
  const expected = writableBatch();
  // Use the real form's setters without depending on widget markup.
  const hook = vi.mocked(useFormik);
  hook.mockClear();
  const onSubmit = renderBatch(writableBatch());

  if (edit !== "unchanged save") {
    const form = hook.mock.results[0].value as FormikProps<BatchFormValues>;
    const draft = structuredClone(form.values);
    for (const values of [draft, expected]) {
      switch (edit) {
        case "unrelated edit":
          values.include_expression = "false";
          break;
        case "explicit clear":
          values.config.placement_scriptlet = "";
          values.config.incus_agent = null;
          values.config.allow_full_copy_at_finalize = false;
          values.config.instance_restriction_overrides.allow_no_ipv4 = false;
          values.constraints = [];
          values.defaults.migration_network = [];
          break;
        case "window delete and reorder":
          values.migration_windows.splice(1, 1);
          values.migration_windows.reverse();
          values.constraints.reverse();
          values.defaults.migration_network.reverse();
          break;
        case "empty pool-project normalisation":
          values.defaults.placement.storage_pool = "";
          values.defaults.placement.target_project = "";
          break;
      }
    }
    expected.defaults.placement.storage_pool ||= "default";
    expected.defaults.placement.target_project ||= "default";
    await act(async () => {
      await form.setValues(draft);
    });
  }

  await submitBatch();
  expect(onSubmit).toHaveBeenCalledTimes(1);
  expect(onSubmit).toHaveBeenCalledWith(expected);
});

const passesLabel = "Maximum top-up passes";
const bytesLabel = "Convergence threshold (bytes)";

test("serializes bounded top-up safely", async () => {
  const batch = writableBatch();
  batch.migration_windows = [];
  delete batch.config.precutover_topup;
  delete batch.config.precutover_topup_max_passes;
  delete batch.config.precutover_topup_converged_bytes;
  const onSubmit = renderBatch(batch);
  await userEvent.click(screen.getByText(/^Settings/));
  const mode = screen.getByLabelText("Pre-cutover top-up");
  const passes = screen.getByLabelText(passesLabel);
  const bytes = screen.getByLabelText(bytesLabel);
  expect(mode).toHaveValue("off");
  expect(passes).toHaveValue(0);
  expect(bytes).toHaveValue(0);
  expect(passes).toBeDisabled();
  expect(bytes).toBeDisabled();

  await userEvent.selectOptions(mode, "bounded");
  fireEvent.change(passes, { target: { value: "4" } });
  fireEvent.change(bytes, { target: { value: "5000000000" } });
  await userEvent.selectOptions(mode, "off");
  await submitBatch();
  expect(onSubmit.mock.calls[0][0].config).toMatchObject({
    precutover_topup: "off",
    precutover_topup_max_passes: 4,
    precutover_topup_converged_bytes: 5000000000,
  });

  await userEvent.selectOptions(mode, "bounded");
  expect(passes).toHaveValue(4);
  expect(bytes).toHaveValue(5000000000);
  await userEvent.clear(passes);
  await userEvent.clear(bytes);
  await submitBatch();
  expect(onSubmit.mock.calls[1][0].config).toMatchObject({
    precutover_topup: "bounded",
    precutover_topup_max_passes: 0,
    precutover_topup_converged_bytes: 0,
  });
});

test.each(["", "off"] as const)(
  "serializes bounded top-up safely (stored %j)",
  async (mode) => {
    const batch = writableBatch();
    batch.config.precutover_topup = mode;
    batch.config.precutover_topup_max_passes = Number.MAX_SAFE_INTEGER;
    batch.config.precutover_topup_converged_bytes = Number.MAX_SAFE_INTEGER;
    const onSubmit = renderBatch(batch);
    await submitBatch();
    expect(onSubmit).toHaveBeenCalledWith(batch);

    await userEvent.click(screen.getByText(/^Settings/));
    const select = screen.getByLabelText("Pre-cutover top-up");
    expect(select).toHaveValue("off");
    await userEvent.selectOptions(select, "bounded");
    await submitBatch();
    expect(onSubmit).toHaveBeenLastCalledWith({
      ...batch,
      config: { ...batch.config, precutover_topup: "bounded" },
    });
  },
);

test.each([
  { field: "precutover_topup_max_passes", label: passesLabel },
  { field: "precutover_topup_converged_bytes", label: bytesLabel },
] as const)("serializes bounded top-up safely ($field)", async (item) => {
  const { field, label } = item;
  const batch = writableBatch();
  batch.config.precutover_topup = "off";
  batch.config[field] = Number.MAX_SAFE_INTEGER + 1;
  const onSubmit = renderBatch(batch);
  await submitBatch();
  expect(onSubmit).not.toHaveBeenCalled();
  expect(screen.getByText(/Select Bounded to edit/)).toBeVisible();
  const input = screen.getByLabelText(label);
  expect(input).toBeDisabled();
  await userEvent.selectOptions(
    screen.getByLabelText("Pre-cutover top-up"),
    "bounded",
  );
  expect(input).toBeEnabled();
  for (const value of ["-1", "1.5", "9007199254740992"]) {
    fireEvent.change(input, { target: { value } });
    await submitBatch();
    expect(screen.getByText(/Use an integer/)).toBeVisible();
    expect(onSubmit).not.toHaveBeenCalled();
  }

  fireEvent.change(input, { target: { value: "9007199254740991" } });
  await submitBatch();
  expect(onSubmit).toHaveBeenCalledTimes(1);
  expect(onSubmit.mock.calls[0][0].config[field]).toBe(Number.MAX_SAFE_INTEGER);
});

test("warns about cold migration and saves the full-copy setting", async () => {
  vi.mocked(useQuery).mockReturnValue({
    data: [{ name: "t1" }],
    isLoading: false,
  } as ReturnType<typeof useQuery>);
  const onSubmit = vi.fn();
  render(
    <MemoryRouter>
      <BatchForm onSubmit={onSubmit} />
    </MemoryRouter>,
  );
  await userEvent.click(screen.getByText(/^Placement/i));
  await userEvent.type(screen.getByLabelText("Name *"), "Batch1");
  await userEvent.selectOptions(
    screen.getByLabelText("Default target *"),
    "t1",
  );
  await userEvent.type(screen.getByLabelText("Filter expression *"), "false");
  await userEvent.click(screen.getByText(/^Settings/));
  expect(
    screen.getByText(
      "VMs without background import will be powered off while all disks are copied in full. Downtime may last several hours.",
    ),
  ).toBeVisible();
  const fullCopy = screen.getByLabelText("Allow full copy at finalize");
  expect(fullCopy).toHaveValue("false");
  await userEvent.selectOptions(fullCopy, "true");
  await userEvent.click(screen.getByRole("button", { name: "Submit" }));
  expect(onSubmit).toHaveBeenCalledTimes(1);
  expect(onSubmit.mock.calls[0][0].config.allow_full_copy_at_finalize).toBe(
    true,
  );
  expect(
    onSubmit.mock.calls[0][0].config.instance_restriction_overrides
      .allow_no_background_import,
  ).toBe(false);
  expect(
    onSubmit.mock.calls[0][0].config.instance_restriction_overrides
      .allow_existing_snapshots,
  ).toBe(false);
});

test("warns about existing snapshots and saves the override", async () => {
  vi.mocked(useQuery).mockReturnValue({
    data: [{ name: "t1" }],
    isLoading: false,
  } as ReturnType<typeof useQuery>);
  const onSubmit = vi.fn();
  render(
    <MemoryRouter>
      <BatchForm onSubmit={onSubmit} />
    </MemoryRouter>,
  );
  await userEvent.click(screen.getByText(/^Placement/i));
  await userEvent.type(screen.getByLabelText("Name *"), "Batch1");
  await userEvent.selectOptions(
    screen.getByLabelText("Default target *"),
    "t1",
  );
  await userEvent.type(screen.getByLabelText("Filter expression *"), "false");
  await userEvent.click(screen.getByText(/^Settings/));
  expect(screen.getByText(existingSnapshotsWarning)).toBeVisible();
  const allow = screen.getByLabelText("Allow existing snapshots");
  expect(allow).toHaveValue("false");
  await userEvent.selectOptions(allow, "true");
  await userEvent.click(screen.getByRole("button", { name: "Submit" }));
  expect(onSubmit).toHaveBeenCalledTimes(1);
  expect(
    onSubmit.mock.calls[0][0].config.instance_restriction_overrides,
  ).toEqual({
    allow_existing_snapshots: true,
    allow_no_background_import: false,
    allow_no_ipv4: false,
    allow_unknown_os: false,
  });
});
