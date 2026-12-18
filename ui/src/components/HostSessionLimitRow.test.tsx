import { render, screen } from "@testing-library/react";
import { expect, test } from "vitest";
import HostSessionLimitRow from "components/HostSessionLimitRow";
import { SourceType } from "util/source";

const connection = {
  endpoint: "vc.example.com",
  username: "admin",
  password: "",
  trusted_server_certificate_fingerprint: "",
};

test.each([
  { stored: undefined, expected: "16 (default)" },
  { stored: 0, expected: "16 (default)" },
  { stored: -1, expected: "No limit" },
  { stored: -5, expected: "No limit" },
  { stored: 7, expected: "7" },
  { stored: 16, expected: "16" },
])(
  "displays the VMware host session limit for $stored",
  ({ stored, expected }) => {
    render(
      <HostSessionLimitRow
        source={{
          name: "vc",
          source_type: SourceType.VMware,
          properties: {
            ...connection,
            import_limit: 50,
            connection_timeout: "10m",
            sync_timeout: "10s",
            sync_limit: 1,
            datacenters: [],
            ...(stored !== undefined && { host_session_limit: stored }),
          },
        }}
      />,
    );

    expect(screen.getByText("Host session limit")).not.toBeNull();
    expect(screen.getByText(expected)).not.toBeNull();
  },
);

test.each([
  { type: SourceType.NSXT, properties: { ...connection, import_limit: 50 } },
  {
    type: SourceType.VROps,
    properties: {
      ...connection,
      auth_source: "LOCAL",
      connection_timeout: "10m",
      sync_timeout: "10m",
    },
  },
])(
  "does not render a host session limit row for $type",
  ({ type, properties }) => {
    const { container } = render(
      <HostSessionLimitRow
        source={{ name: "other", source_type: type, properties }}
      />,
    );

    expect(container.firstChild).toBeNull();
    expect(screen.queryByText("Host session limit")).toBeNull();
  },
);
