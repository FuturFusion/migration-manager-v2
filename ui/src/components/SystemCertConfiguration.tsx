import { Alert } from "react-bootstrap";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import {
  fetchSystemCertificateStatus,
  updateSystemCertificate,
} from "api/settings";
import SystemCertForm from "components/SystemCertForm";
import { useNotification } from "context/notificationContext";
import {
  SystemCertificate,
  SystemCertificateRenewalResult,
  SystemCertificateStatus,
} from "types/settings";

const sevenDays = 7 * 24 * 60 * 60 * 1000;

const renewalResultTexts: Record<SystemCertificateRenewalResult, string> = {
  not_configured: "Last renewal check: ACME was not configured.",
  not_due: "Last renewal check: renewal was not due.",
  blocked_active_migrations:
    "Last renewal check skipped because migrations may have workers that trust the current certificate.",
  queue_check_failed:
    "Last renewal check failed while checking the migration queue.",
  certificate_update_failed:
    "Last renewal check failed while preparing or obtaining a certificate.",
  install_failed:
    "Last renewal check failed before or during certificate installation.",
  renewed: "Last renewal check renewed the server certificate.",
};

// formatUTC formats a timestamp as YYYY-MM-DD HH:mm:ss UTC, or returns null when it is not a valid date.
const formatUTC = (value: string): string | null => {
  const date = new Date(value);
  if (isNaN(date.getTime())) {
    return null;
  }

  return date
    .toISOString()
    .replace("T", " ")
    .replace(/\.\d+Z$/, " UTC");
};

// The expiry warnings compare with readAt, the time of the last successful read of the status.
const CertificateStatusPanel = ({
  status,
  readAt,
}: {
  status: SystemCertificateStatus;
  readAt: number;
}) => {
  const expiry = status.expires_at ? formatUTC(status.expires_at) : null;
  const expiresAt = status.expires_at
    ? new Date(status.expires_at).getTime()
    : NaN;
  const now = readAt;
  const lastCheck = status.last_check;

  return (
    <div className="mb-3">
      <h5>Server certificate status</h5>
      {expiry ? <div>Expires at {expiry}</div> : <div>Expiry unknown.</div>}
      {expiry && expiresAt <= now && (
        <Alert variant="danger">Certificate has expired.</Alert>
      )}
      {expiry && expiresAt > now && expiresAt <= now + sevenDays && (
        <Alert variant="warning">Certificate expires within 7 days.</Alert>
      )}
      <div>ACME configured: {status.acme_configured ? "Yes" : "No"}</div>
      {lastCheck ? (
        <>
          <div>
            {renewalResultTexts[lastCheck.result] ??
              "Last renewal check result is unknown."}
          </div>
          <div>
            Completed at{" "}
            {formatUTC(lastCheck.completed_at) ?? "an unknown time"}
          </div>
        </>
      ) : (
        <div>
          No completed renewal check recorded since this server started.
        </div>
      )}
      <div className="text-muted">
        The last renewal check is historical and may refer to an earlier
        certificate or ACME configuration.
      </div>
    </div>
  );
};

const SystemCertConfiguration = () => {
  const { notify } = useNotification();
  const queryClient = useQueryClient();

  const {
    data: status,
    dataUpdatedAt,
    error,
    isLoading,
  } = useQuery({
    queryKey: ["system_certificate"],
    queryFn: fetchSystemCertificateStatus,
    retry: false,
  });

  const onSubmit = (certificate: SystemCertificate) => {
    updateSystemCertificate(JSON.stringify(certificate, null, 2))
      .then((response) => {
        if (response.error_code == 0) {
          notify.success(`System certificate updated`);
          return;
        }
        notify.error(response.error);
      })
      .catch((e) => {
        notify.error(`Error during system certificate update: ${e}`);
      })
      .finally(async () => {
        // An invalidation reuses a first read that is still running, so cancel that read first.
        await queryClient.cancelQueries({ queryKey: ["system_certificate"] });
        await queryClient.invalidateQueries({
          queryKey: ["system_certificate"],
        });
      });
  };

  return (
    <>
      {isLoading && <div>Loading server certificate status...</div>}
      {error && <div>Unable to load server certificate status.</div>}
      {!isLoading && !error && status && (
        <CertificateStatusPanel status={status} readAt={dataUpdatedAt} />
      )}
      <SystemCertForm onSubmit={onSubmit} />
    </>
  );
};

export default SystemCertConfiguration;
