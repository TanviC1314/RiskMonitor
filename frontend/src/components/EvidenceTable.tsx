import type { Evidence } from "../api/types.ts";
import { cell, formatTime, humanise } from "../lib/format.ts";

export function EvidenceTable({ evidence }: { evidence: Evidence[] }) {
  return (
    <div className="panel overflow-x-auto">
      <table className="data-table">
        <thead>
          <tr>
            <th>Time</th>
            <th>Part played</th>
            <th>Event</th>
            <th>Side</th>
            <th>Price</th>
            <th>Quantity</th>
            <th>Order</th>
            <th>Trade</th>
            <th>Event ID</th>
          </tr>
        </thead>
        <tbody>
          {evidence.map(({ event_id, role, event_ts, event }) => (
            <tr key={event_id}>
              <td>{formatTime(event_ts, true)}</td>
              <td className={role === "OPPOSITE_EXECUTION" ? "font-semibold" : ""}>
                {role === "ORDER" ? "Large order" : humanise(role)}
              </td>
              <td>{humanise(cell(event.event_type))}</td>
              <td>{cell(event.side)}</td>
              <td>{cell(event.price)}</td>
              <td>{cell(event.quantity)}</td>
              <td>{cell(event.order_id)}</td>
              <td>{cell(event.trade_id)}</td>
              <td className="font-mono text-xs text-ink-2">{event_id}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}
