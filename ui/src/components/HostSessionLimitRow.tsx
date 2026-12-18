import { FC } from "react";
import { Source, VMwareProperties } from "types/source";
import { SourceType } from "util/source";

interface Props {
  source: Source | null;
}

const HostSessionLimitRow: FC<Props> = ({ source }) => {
  if (source?.source_type !== SourceType.VMware) {
    return null;
  }

  const limit = (source.properties as VMwareProperties).host_session_limit;
  let value = "16 (default)";
  if (limit !== undefined && limit !== 0) {
    value = limit < 0 ? "No limit" : String(limit);
  }

  return (
    <div className="row">
      <div className="col-2 detail-table-header">Host session limit</div>
      <div className="col-10 detail-table-cell">{value}</div>
    </div>
  );
};

export default HostSessionLimitRow;
