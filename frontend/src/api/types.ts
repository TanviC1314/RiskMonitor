// Mirrors the API's response models. A backend test fails if the field names drift apart.

export type Severity = "LOW" | "MEDIUM" | "HIGH";

export interface AlertSummary {
  alert_id: string;
  category: string;
  account_id: string;
  instrument_id: string;
  detected_at: string;
  event_from: string;
  event_to: string;
  risk_score: number;
  severity: Severity;
}

export interface ScoreComponent {
  name: string;
  points: number;
  maximum: number;
  explanation: string;
}

export interface RuleHit {
  rule_id: string;
  version: number;
  parameters: Record<string, number>;
}

export interface Evidence {
  event_id: string;
  role: string;
  event_ts: string;
  event: Record<string, unknown>;
}

export interface AlertDetail extends AlertSummary {
  explanation: string;
  score_breakdown: ScoreComponent[];
  triggered_rules: RuleHit[];
  transaction_ids: string[];
  code_version: string;
  evidence: Evidence[];
}

export interface Page<T> {
  items: T[];
  next_cursor: string | null;
}
