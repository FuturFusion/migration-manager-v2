import { MemoryRouter } from "react-router";
import { act, fireEvent, render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { expect, test, vi } from "vitest";
import TargetForm from "components/TargetForm";
import { TargetType } from "util/target";

test("renders and submit TargetForm with OIDC auth", async () => {
  const handleSubmit = vi.fn();

  render(
    <MemoryRouter>
      <TargetForm onSubmit={handleSubmit} />
    </MemoryRouter>,
  );

  const nameInput = screen.getByLabelText("Name *");
  const endpointInput = screen.getByLabelText("Endpoint *");
  const submitButton = screen.getByText("Submit");

  await userEvent.type(nameInput, "Target1");
  await userEvent.type(endpointInput, "192.168.1.10");

  await act(async () => {
    await fireEvent.click(submitButton);
  });

  expect(screen.queryByLabelText("TLS Client key")).not.toBeInTheDocument();
  expect(screen.queryByLabelText("TLS Client cert")).not.toBeInTheDocument();
  // Check if onSubmit was called with correct data
  expect(handleSubmit).toHaveBeenCalledTimes(1);
  expect(handleSubmit).toHaveBeenCalledWith({
    name: "Target1",
    target_type: TargetType.Incus,
    properties: {
      connection_timeout: "5m",
      endpoint: "192.168.1.10",
      tls_client_cert: "",
      tls_client_key: "",
      trusted_server_certificate_fingerprint: "",
      create_limit: 10,
      import_limit: 50,
      worker_lookahead: 0,
    },
  });
});

test("renders and submit TargetForm with TLS auth", async () => {
  const handleSubmit = vi.fn();

  render(
    <MemoryRouter>
      <TargetForm onSubmit={handleSubmit} />
    </MemoryRouter>,
  );

  const authTypeInput = screen.getByLabelText("Auth type");
  await userEvent.selectOptions(authTypeInput, "tls");

  const nameInput = screen.getByLabelText("Name *");
  const endpointInput = screen.getByLabelText("Endpoint *");
  const tlsClientCertInput = screen.getByLabelText("TLS Client cert");
  const tlsClientKeyInput = screen.getByLabelText("TLS Client key");
  const fingerprintInput = screen.getByLabelText(
    "Server certificate fingerprint",
  );
  const submitButton = screen.getByText("Submit");

  await userEvent.type(nameInput, "Target2");
  await userEvent.type(tlsClientCertInput, "foo");
  await userEvent.type(tlsClientKeyInput, "bar");
  await userEvent.type(fingerprintInput, "abc");
  await userEvent.type(endpointInput, "192.168.1.11");

  await act(async () => {
    await fireEvent.click(submitButton);
  });

  // Check if onSubmit was called with correct data
  expect(handleSubmit).toHaveBeenCalledTimes(1);
  expect(handleSubmit).toHaveBeenCalledWith({
    name: "Target2",
    target_type: TargetType.Incus,
    properties: {
      connection_timeout: "5m",
      endpoint: "192.168.1.11",
      tls_client_cert: "foo",
      tls_client_key: "bar",
      trusted_server_certificate_fingerprint: "abc",
      create_limit: 10,
      import_limit: 50,
      worker_lookahead: 0,
    },
  });
});

test("round-trips all writable fields", async () => {
  const target = {
    name: "Target4",
    target_type: TargetType.Incus,
    properties: {
      endpoint: "192.168.1.13",
      tls_client_cert: "test cert",
      tls_client_key: "test key",
      trusted_server_certificate_fingerprint: "abc",
      import_limit: 7,
      create_limit: 3,
      worker_lookahead: 2,
      connection_timeout: "2m",
    },
  } as const;
  const onSubmit = vi.fn();
  render(
    <MemoryRouter>
      <TargetForm target={target} onSubmit={onSubmit} />
    </MemoryRouter>,
  );

  await userEvent.click(screen.getByRole("button", { name: "Submit" }));
  expect(onSubmit).toHaveBeenCalledTimes(1);
  expect(onSubmit).toHaveBeenCalledWith(target);
});

test("keeps worker_lookahead when a target is edited", async () => {
  const handleSubmit = vi.fn();

  render(
    <MemoryRouter>
      <TargetForm
        target={{
          name: "Target3",
          target_type: TargetType.Incus,
          properties: {
            endpoint: "192.168.1.12",
            tls_client_cert: "",
            tls_client_key: "",
            trusted_server_certificate_fingerprint: "",
            import_limit: 4,
            create_limit: 2,
            worker_lookahead: 3,
            connection_timeout: "1m",
          },
        }}
        onSubmit={handleSubmit}
      />
    </MemoryRouter>,
  );

  expect(screen.getByLabelText("Worker lookahead")).toHaveValue(3);

  await act(async () => {
    await fireEvent.click(screen.getByText("Submit"));
  });

  expect(handleSubmit).toHaveBeenCalledTimes(1);
  expect(handleSubmit.mock.calls[0][0].properties.worker_lookahead).toBe(3);
});
