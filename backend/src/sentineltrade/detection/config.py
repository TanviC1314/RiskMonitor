"""Rule thresholds. Illustrative starting values for synthetic data, not regulatory limits."""

from __future__ import annotations

from pydantic import BaseModel, ConfigDict, Field, model_validator


class _Model(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")


class SpoofingParameters(_Model):
    size_multiple: float = Field(default=5.0, gt=1)
    cancel_within_seconds: float = Field(default=10.0, gt=0)
    max_filled_fraction: float = Field(default=0.10, ge=0, lt=1)
    opposite_window_seconds: float = Field(default=30.0, gt=0)
    baseline_window_seconds: float = Field(default=300.0, gt=0)
    min_baseline_orders: int = Field(default=20, ge=1)
    repetition_window_seconds: float = Field(default=300.0, gt=0)


class SpoofingConfig(_Model):
    parameters: SpoofingParameters = SpoofingParameters()
    # instrument_id -> the parameters that differ for it
    instrument_overrides: dict[str, dict[str, float]] = Field(default_factory=dict)

    @model_validator(mode="after")
    def _overrides_are_valid(self) -> SpoofingConfig:
        for instrument_id in self.instrument_overrides:
            self.for_instrument(instrument_id)  # fail at load time, not mid-stream
        return self

    def for_instrument(self, instrument_id: str) -> SpoofingParameters:
        override = self.instrument_overrides.get(instrument_id)
        if not override:
            return self.parameters
        return SpoofingParameters.model_validate(self.parameters.model_dump() | override)
