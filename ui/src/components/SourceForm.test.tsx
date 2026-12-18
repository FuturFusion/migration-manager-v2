import { MemoryRouter } from "react-router";
import { act, fireEvent, render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { expect, test, vi } from "vitest";
import SourceForm from "components/SourceForm";
import { Source, VMwareProperties } from "types/source";
import { SourceType } from "util/source";

interface FingerprintModalProps {
  show: boolean;
  handleConfirm: () => void;
}

vi.mock("components/TLSFingerprintConfirmModal", () => ({
  default: function ConfirmModal(props: FingerprintModalProps) {
    if (!props.show) {
      return null;
    }

    return (
      <button type="button" onClick={props.handleConfirm}>
        Confirm
      </button>
    );
  },
}));

const transportWarning =
  "Warning: NBD transfers disk data in clear text. Anyone able to observe the connection may read the disk contents.";

const vmwareProperties = {
  endpoint: "vc.example.com",
  username: "admin",
  password: "secret",
  trusted_server_certificate_fingerprint: "",
  import_limit: 50,
  connection_timeout: "10m",
  sync_timeout: "10s",
  sync_limit: 1,
  datacenters: ["/..."],
};

test("round-trips all writable fields", async () => {
  const source = {
    name: "Source1",
    source_type: SourceType.VMware,
    properties: {
      ...vmwareProperties,
      trusted_server_certificate_fingerprint: "abc",
      trusted_server_certificate: "stored certificate",
      trusted_server_ca_certificates: ["stored CA"],
      import_limit: 7,
      connection_timeout: "6m",
      sync_timeout: "20s",
      sync_limit: 3,
      datacenters: ["/east", "/west"],
      disk_library: "vddk",
      transports: ["nbdssl"],
      nfc_sessions: 2,
      nfc_requests_in_flight: 8,
      nfc_buffer_size_64kb: 16,
      nfc_buffer_count: 32,
      nfc_read_ahead_kb: 128,
      nfc_read_ahead_depth: 4,
      host_session_limit: 5,
      host_nfc_memory_limit_mib: 96,
    },
  } as Source;
  const onSubmit = vi.fn();
  render(
    <MemoryRouter>
      <SourceForm source={source} onSubmit={onSubmit} />
    </MemoryRouter>,
  );

  await userEvent.click(screen.getByRole("button", { name: "Submit" }));
  expect(onSubmit).toHaveBeenCalledTimes(1);
  expect(onSubmit).toHaveBeenCalledWith(source);
});

test("renders and submit SourceForm", async () => {
  const handleSubmit = vi.fn();

  render(
    <MemoryRouter>
      <SourceForm onSubmit={handleSubmit} />
    </MemoryRouter>,
  );

  const nameInput = screen.getByLabelText("Name *");
  const endpointInput = screen.getByLabelText("Endpoint *");
  const usernameInput = screen.getByLabelText("Username *");
  const passwordInput = screen.getByLabelText("Password");
  const submitButton = screen.getByText("Submit");

  await userEvent.type(nameInput, "Source1");
  await userEvent.type(endpointInput, "192.168.1.10");
  await userEvent.type(usernameInput, "admin");
  await userEvent.type(passwordInput, "admin");

  await act(async () => {
    await fireEvent.click(submitButton);
  });

  // Check if onSubmit was called with correct data
  expect(handleSubmit).toHaveBeenCalledTimes(1);
  expect(handleSubmit).toHaveBeenCalledWith({
    name: "Source1",
    source_type: SourceType.VMware,
    properties: {
      endpoint: "192.168.1.10",
      username: "admin",
      password: "admin",
      trusted_server_certificate_fingerprint: "",
      import_limit: 50,
      connection_timeout: "10m",
      sync_timeout: "10s",
      sync_limit: 1,
      datacenters: [],
      disk_library: "openvddk",
      transports: ["nbdssl"],
    },
  });
  expect(handleSubmit.mock.calls[0][0].properties).not.toHaveProperty(
    "trusted_server_certificate",
  );
  expect(handleSubmit.mock.calls[0][0].properties).not.toHaveProperty(
    "trusted_server_ca_certificates",
  );
});

test("keeps the disk library and defaults legacy VMware sources to NBDSSL", async () => {
  const handleSubmit = vi.fn();
  render(
    <MemoryRouter>
      <SourceForm
        source={{
          name: "vc",
          source_type: SourceType.VMware,
          properties: {
            ...vmwareProperties,
            disk_library: "vmware",
          },
        }}
        onSubmit={handleSubmit}
      />
    </MemoryRouter>,
  );
  expect(screen.getByLabelText("Disk library")).toHaveProperty(
    "value",
    "vmware",
  );
  expect(screen.getByText("NBDSSL only (default)")).toHaveProperty(
    "selected",
    true,
  );
  expect(screen.queryByText(transportWarning)).toBeNull();
  await userEvent.click(screen.getByText("Submit"));
  expect(handleSubmit).toHaveBeenCalledWith(
    expect.objectContaining({
      properties: expect.objectContaining({
        disk_library: "vmware",
        transports: ["nbdssl"],
      }),
    }),
  );
});

test("warns only when the selected disk transport permits NBD", async () => {
  const handleSubmit = vi.fn();
  render(
    <MemoryRouter>
      <SourceForm onSubmit={handleSubmit} />
    </MemoryRouter>,
  );
  const transport = screen.getByLabelText("Disk transport");
  expect(transport).toHaveProperty("length", 3);
  expect(transport).toHaveProperty("value", "nbdssl");
  expect(screen.queryByText(transportWarning)).toBeNull();

  await userEvent.selectOptions(transport, "Prefer NBDSSL, allow NBD");
  expect(transport).toHaveProperty("value", "nbdssl,nbd");
  expect(screen.queryByText(transportWarning)).not.toBeNull();

  await userEvent.selectOptions(transport, "NBDSSL only (default)");
  expect(transport).toHaveProperty("value", "nbdssl");
  expect(screen.queryByText(transportWarning)).toBeNull();

  await userEvent.selectOptions(transport, "NBD only");
  expect(transport).toHaveProperty("value", "nbd");
  expect(screen.queryByText(transportWarning)).not.toBeNull();

  await userEvent.type(screen.getByLabelText("Name *"), "vc");
  await userEvent.type(screen.getByLabelText("Endpoint *"), "vc.example.com");
  await userEvent.type(screen.getByLabelText("Username *"), "admin");
  await userEvent.click(screen.getByText("Submit"));
  expect(handleSubmit).toHaveBeenCalledWith(
    expect.objectContaining({
      properties: expect.objectContaining({ transports: ["nbd"] }),
    }),
  );
});

test("keeps transport order and NFC overrides when changing libraries", async () => {
  const handleSubmit = vi.fn();
  const nfc = {
    nfc_sessions: 2,
    nfc_requests_in_flight: 12,
    nfc_buffer_size_64kb: 8,
    nfc_buffer_count: 4,
    nfc_read_ahead_kb: -1,
    nfc_read_ahead_depth: 16,
  };
  render(
    <MemoryRouter>
      <SourceForm
        source={{
          name: "vc",
          source_type: SourceType.VMware,
          properties: {
            ...vmwareProperties,
            disk_library: "openvddk",
            transports: ["nbdssl", "nbd"],
            ...nfc,
          },
        }}
        onSubmit={handleSubmit}
      />
    </MemoryRouter>,
  );
  expect(screen.getByLabelText("Disk transport")).toHaveProperty(
    "value",
    "nbdssl,nbd",
  );
  expect(screen.queryByText(transportWarning)).not.toBeNull();
  await userEvent.selectOptions(
    screen.getByLabelText("Disk library"),
    "vmware",
  );
  await userEvent.click(screen.getByText("Submit"));
  expect(handleSubmit).toHaveBeenCalledWith(
    expect.objectContaining({
      properties: expect.objectContaining({
        disk_library: "vmware",
        transports: ["nbdssl", "nbd"],
        ...nfc,
      }),
    }),
  );
});

const vmwareSource = (stored?: number): Source => ({
  name: "vc",
  source_type: SourceType.VMware,
  properties: {
    ...vmwareProperties,
    ...(stored !== undefined && { host_session_limit: stored }),
  },
});

const renderSourceForm = (source?: Source, entry = "/") => {
  const handleSubmit = vi.fn<(values: Source) => void>();
  render(
    <MemoryRouter initialEntries={[entry]}>
      <SourceForm source={source} onSubmit={handleSubmit} />
    </MemoryRouter>,
  );
  return handleSubmit;
};

const fillRequiredFields = async () => {
  await userEvent.type(screen.getByLabelText("Name *"), "vc");
  await userEvent.type(screen.getByLabelText("Endpoint *"), "vc.example.com");
  await userEvent.type(screen.getByLabelText("Username *"), "admin");
};

const changeHostSessionLimit = async (entered: string) => {
  const input = screen.getByLabelText("Host session limit");
  if (entered === "") {
    await userEvent.clear(input);
  } else {
    await act(async () => {
      await fireEvent.change(input, { target: { value: entered } });
    });
  }
};

const expectSubmission = (
  handleSubmit: ReturnType<typeof renderSourceForm>,
  expected: number | undefined,
  type: Source["source_type"] = SourceType.VMware,
) => {
  expect(handleSubmit).toHaveBeenCalledTimes(1);
  const submitted = handleSubmit.mock.calls[0][0];
  expect(submitted.source_type).toBe(type);
  if (expected === undefined) {
    expect(submitted.properties).not.toHaveProperty("host_session_limit");
  } else {
    expect(submitted.properties).toHaveProperty("host_session_limit", expected);
  }
};

test.each([
  { stored: undefined, value: "", expected: undefined },
  { stored: -1, value: "-1", expected: -1 },
  { stored: 7, value: "7", expected: 7 },
  { stored: 16, value: "16", expected: 16 },
  { stored: 0, value: "0", expected: undefined },
])(
  "saves unchanged VMware host session limit $stored",
  async ({ stored, value, expected }) => {
    const handleSubmit = renderSourceForm(vmwareSource(stored));
    const input = screen.getByLabelText("Host session limit");
    expect(input).toHaveProperty("value", value);
    await userEvent.click(screen.getByText("Submit"));
    expectSubmission(handleSubmit, expected);
  },
);

test.each([
  { stored: 7, entered: "-1", expected: -1 },
  { stored: -1, entered: "7", expected: 7 },
  { stored: 7, entered: "", expected: undefined },
  { stored: -1, entered: "", expected: undefined },
  { stored: 7, entered: "0", expected: undefined },
  { stored: -1, entered: "0", expected: undefined },
])(
  "changes VMware host session limit from $stored to $entered",
  async ({ stored, entered, expected }) => {
    const handleSubmit = renderSourceForm(vmwareSource(stored));
    await changeHostSessionLimit(entered);
    await userEvent.click(screen.getByText("Submit"));
    expectSubmission(handleSubmit, expected);
  },
);

test.each([
  { entered: "-1", expected: -1 },
  { entered: "0", expected: undefined },
  { entered: "1", expected: 1 },
  { entered: "17", expected: 17 },
])(
  "creates a VMware source with host session limit $entered",
  async ({ entered, expected }) => {
    const handleSubmit = renderSourceForm();
    const input = screen.getByLabelText("Host session limit");
    expect(input).toHaveProperty("value", "");
    expect(input).toHaveProperty("min", "-1");
    expect(input).toHaveProperty("step", "1");
    expect(input).toHaveProperty("max", "");
    await fillRequiredFields();
    await changeHostSessionLimit(entered);
    await userEvent.click(screen.getByText("Submit"));
    expectSubmission(handleSubmit, expected);
  },
);

test.each([
  { entered: "-2", error: "Host session limit must be -1 or greater" },
  { entered: "1.5", error: "Host session limit must be an integer" },
])(
  "rejects invalid VMware host session limit $entered",
  async ({ entered, error }) => {
    const handleSubmit = renderSourceForm();
    await fillRequiredFields();
    await changeHostSessionLimit(entered);
    await userEvent.click(screen.getByText("Submit"));
    expect(await screen.findByText(error)).not.toBeNull();
    expect(handleSubmit).toHaveBeenCalledTimes(0);
  },
);

test.each([
  { type: SourceType.NSXT, entered: "" },
  { type: SourceType.VROps, entered: "" },
  { type: SourceType.NSXT, entered: "7" },
  { type: SourceType.VROps, entered: "7" },
  { type: SourceType.NSXT, entered: "-2" },
  { type: SourceType.VROps, entered: "-2" },
])(
  "hides and omits the VMware host session limit when switching to $type with $entered",
  async ({ type, entered }) => {
    const handleSubmit = renderSourceForm();
    if (entered !== "") {
      await changeHostSessionLimit(entered);
    }
    await userEvent.selectOptions(screen.getByLabelText("Source type"), type);
    expect(screen.queryByLabelText("Host session limit")).toBeNull();
    await fillRequiredFields();
    await userEvent.click(screen.getByText("Submit"));
    expectSubmission(handleSubmit, undefined, type);
  },
);

test("keeps the VMware host session limit when confirming a certificate fingerprint", async () => {
  const handleSubmit = renderSourceForm(vmwareSource(-1), "/?fingerprint=abc");
  await userEvent.click(screen.getByText("Confirm"));
  expectSubmission(handleSubmit, -1);
});

test("omits disk transport when switching to NSX-T", async () => {
  const handleSubmit = vi.fn();
  render(
    <MemoryRouter>
      <SourceForm onSubmit={handleSubmit} />
    </MemoryRouter>,
  );
  await userEvent.selectOptions(screen.getByLabelText("Disk transport"), "nbd");
  await userEvent.selectOptions(
    screen.getByLabelText("Source type"),
    SourceType.NSXT,
  );
  expect(screen.queryByLabelText("Disk transport")).toBeNull();
  expect(screen.queryByText(transportWarning)).toBeNull();
  await userEvent.type(screen.getByLabelText("Name *"), "nsx");
  await userEvent.type(screen.getByLabelText("Endpoint *"), "nsx.example.com");
  await userEvent.type(screen.getByLabelText("Username *"), "admin");
  await userEvent.click(screen.getByText("Submit"));
  expect(handleSubmit).toHaveBeenCalledTimes(1);
  expect(handleSubmit.mock.calls[0][0].properties).not.toHaveProperty(
    "transports",
  );
});

test("submits only vROps connection properties and hides VMware settings", async () => {
  const handleSubmit = vi.fn();
  render(
    <MemoryRouter>
      <SourceForm onSubmit={handleSubmit} />
    </MemoryRouter>,
  );
  await userEvent.selectOptions(
    screen.getByLabelText("Source type"),
    SourceType.VROps,
  );
  expect(screen.queryByLabelText("Import limit")).toBeNull();
  expect(screen.queryByLabelText("Datacenters")).toBeNull();
  expect(screen.queryByLabelText("VM concurrent sync limit")).toBeNull();
  expect(screen.queryByLabelText("Disk transport")).toBeNull();
  await userEvent.type(screen.getByLabelText("Name *"), "ops");
  await userEvent.type(
    screen.getByLabelText("Endpoint *"),
    "https://ops.example.com",
  );
  await userEvent.type(screen.getByLabelText("Username *"), "admin");
  await userEvent.type(screen.getByLabelText("Password"), "secret");
  await userEvent.click(screen.getByText("Submit"));
  expect(handleSubmit.mock.calls[0][0].properties).not.toHaveProperty(
    "transports",
  );
  expect(handleSubmit).toHaveBeenCalledWith({
    name: "ops",
    source_type: SourceType.VROps,
    properties: {
      endpoint: "https://ops.example.com",
      username: "admin",
      password: "secret",
      auth_source: "LOCAL",
      trusted_server_certificate_fingerprint: "",
      trusted_server_certificate: undefined,
      trusted_server_ca_certificates: undefined,
      connection_timeout: "10m",
      sync_timeout: "10m",
    },
  });
});

const fingerprintA = Array(16).fill("AB:CD").join(":");
const formattedFingerprintA = "aBcD".repeat(16);
const fingerprintB = "ef12".repeat(16);
const certificateA = "Y2VydGlmaWNhdGUtYQ==";
const caCertificates = ["ca-z", "ca-a", "ca-z"];

const trustedSource = (overrides: Partial<VMwareProperties> = {}): Source => ({
  name: "vc",
  source_type: SourceType.VMware,
  properties: {
    ...vmwareProperties,
    trusted_server_certificate_fingerprint: fingerprintA,
    trusted_server_certificate: certificateA,
    trusted_server_ca_certificates: [...caCertificates],
    ...overrides,
  },
});

const submittedProperties = (
  handleSubmit: ReturnType<typeof renderSourceForm>,
) => {
  expect(handleSubmit).toHaveBeenCalledTimes(1);
  return handleSubmit.mock.calls[0][0].properties as VMwareProperties;
};

const replaceField = async (label: string, value: string) => {
  const input = screen.getByLabelText(label);
  await userEvent.clear(input);
  if (value !== "") {
    await userEvent.type(input, value);
  }
};

test.each([
  { label: "a fingerprint", fingerprint: fingerprintA },
  { label: "no fingerprint", fingerprint: "" },
])(
  "keeps the VMware certificate and CA certificates on an unchanged save with $label",
  async ({ fingerprint }) => {
    const handleSubmit = renderSourceForm(
      trustedSource({ trusted_server_certificate_fingerprint: fingerprint }),
    );
    await userEvent.click(screen.getByText("Submit"));
    const properties = submittedProperties(handleSubmit);
    expect(properties.trusted_server_certificate_fingerprint).toBe(fingerprint);
    expect(properties.trusted_server_certificate).toBe(certificateA);
    expect(properties.trusted_server_ca_certificates).toStrictEqual(
      caCertificates,
    );
  },
);

test.each([
  { entered: "3", expected: 3 },
  { entered: "", expected: undefined },
  { entered: "0", expected: undefined },
])(
  "keeps VMware trust when only the host session limit changes to '$entered'",
  async ({ entered, expected }) => {
    const handleSubmit = renderSourceForm(
      trustedSource({ host_session_limit: 7 }),
    );
    await changeHostSessionLimit(entered);
    await userEvent.click(screen.getByText("Submit"));
    const properties = submittedProperties(handleSubmit);
    expect(properties.trusted_server_certificate).toBe(certificateA);
    expect(properties.trusted_server_ca_certificates).toStrictEqual(
      caCertificates,
    );
    if (expected === undefined) {
      expect(properties).not.toHaveProperty("host_session_limit");
    } else {
      expect(properties).toHaveProperty("host_session_limit", expected);
    }
  },
);

test("omits trust fields that the stored VMware source does not have", async () => {
  const handleSubmit = renderSourceForm(vmwareSource());
  await userEvent.click(screen.getByText("Submit"));
  const properties = submittedProperties(handleSubmit);
  expect(properties).not.toHaveProperty("trusted_server_certificate");
  expect(properties).not.toHaveProperty("trusted_server_ca_certificates");
});

test("keeps an empty stored VMware CA list", async () => {
  const handleSubmit = renderSourceForm(
    trustedSource({
      trusted_server_certificate: undefined,
      trusted_server_ca_certificates: [],
    }),
  );
  await userEvent.click(screen.getByText("Submit"));
  const properties = submittedProperties(handleSubmit);
  expect(properties).not.toHaveProperty("trusted_server_certificate");
  expect(properties.trusted_server_ca_certificates).toStrictEqual([]);
});

test("drops the VMware certificate but keeps the CA certificates when the endpoint changes", async () => {
  const handleSubmit = renderSourceForm(trustedSource());
  await replaceField("Endpoint *", "vc2.example.com");
  await userEvent.click(screen.getByText("Submit"));
  const properties = submittedProperties(handleSubmit);
  expect(properties.endpoint).toBe("vc2.example.com");
  expect(properties.trusted_server_certificate_fingerprint).toBe(fingerprintA);
  expect(properties).not.toHaveProperty("trusted_server_certificate");
  expect(properties.trusted_server_ca_certificates).toStrictEqual(
    caCertificates,
  );
});

test("drops the VMware certificate but keeps the CA certificates when the fingerprint changes", async () => {
  const handleSubmit = renderSourceForm(trustedSource());
  await replaceField("Server certificate fingerprint", fingerprintB);
  await userEvent.click(screen.getByText("Submit"));
  const properties = submittedProperties(handleSubmit);
  expect(properties.trusted_server_certificate_fingerprint).toBe(fingerprintB);
  expect(properties).not.toHaveProperty("trusted_server_certificate");
  expect(properties.trusted_server_ca_certificates).toStrictEqual(
    caCertificates,
  );
});

test.each([
  { stored: fingerprintA, entered: formattedFingerprintA },
  { stored: formattedFingerprintA, entered: fingerprintA },
])(
  "keeps the VMware certificate when only the fingerprint format changes from $stored",
  async ({ stored, entered }) => {
    const handleSubmit = renderSourceForm(
      trustedSource({ trusted_server_certificate_fingerprint: stored }),
    );
    await replaceField("Server certificate fingerprint", entered);
    await userEvent.click(screen.getByText("Submit"));
    const properties = submittedProperties(handleSubmit);
    expect(properties.trusted_server_certificate_fingerprint).toBe(entered);
    expect(properties.trusted_server_certificate).toBe(certificateA);
  },
);

test("drops the VMware certificate but keeps the CA certificates when the fingerprint is cleared", async () => {
  const handleSubmit = renderSourceForm(trustedSource());
  await replaceField("Server certificate fingerprint", "");
  await userEvent.click(screen.getByText("Submit"));
  const properties = submittedProperties(handleSubmit);
  expect(properties.trusted_server_certificate_fingerprint).toBe("");
  expect(properties).not.toHaveProperty("trusted_server_certificate");
  expect(properties.trusted_server_ca_certificates).toStrictEqual(
    caCertificates,
  );
});

test("submits the confirmed fingerprint without the old VMware certificate", async () => {
  const handleSubmit = renderSourceForm(
    trustedSource(),
    `/?fingerprint=${fingerprintB}`,
  );
  await userEvent.click(screen.getByText("Confirm"));
  const properties = submittedProperties(handleSubmit);
  expect(properties.trusted_server_certificate_fingerprint).toBe(fingerprintB);
  expect(properties).not.toHaveProperty("trusted_server_certificate");
  expect(properties.trusted_server_ca_certificates).toStrictEqual(
    caCertificates,
  );
});

test("keeps the vROps trust fields when the endpoint changes", async () => {
  const handleSubmit = renderSourceForm({
    name: "vrops",
    source_type: SourceType.VROps,
    properties: {
      endpoint: "vrops.example.com",
      username: "vrops-user",
      password: "vrops-password",
      auth_source: "LOCAL",
      trusted_server_certificate_fingerprint: fingerprintA,
      trusted_server_certificate: certificateA,
      trusted_server_ca_certificates: [...caCertificates],
      connection_timeout: "12m",
      sync_timeout: "15m",
    },
  });
  await replaceField("Endpoint *", "vrops2.example.com");
  await userEvent.click(screen.getByText("Submit"));
  expect(handleSubmit).toHaveBeenCalledTimes(1);
  const properties = handleSubmit.mock.calls[0][0].properties;
  expect(properties).toHaveProperty("endpoint", "vrops2.example.com");
  expect(properties).toHaveProperty("trusted_server_certificate", certificateA);
  expect(properties).toHaveProperty(
    "trusted_server_ca_certificates",
    caCertificates,
  );
});
