from typing import Any, Dict
from models import Card
from datetime import timedelta, datetime, timezone
import pytz
from rdf_converter import convert_cim_rdf_to_json
import yaml
from pathlib import Path

# The CSA business day is the Central European day (pytz, like handlers.py).
BUSINESS_TIME_ZONE = pytz.timezone("Europe/Berlin")


# Load card configuration from YAML file
path = Path(__file__).parent.joinpath("cards.yaml")
with open(path, "r", encoding="utf-8") as f:
    config = yaml.safe_load(f)


class CardFactory:
    def __init__(self):
        self._builders = {
            "sar": SarProfileCardBuilder(),
            "ras": RasProfileCardBuilder(),
        }

    def build(self, card_type: str, card_fields: Dict[str, Any], data: Any) -> Card:
        builder = self._builders[card_type]
        return builder.build(content=data, card_fields=card_fields)

    def apply_post_enrichment_fields(self, card_type: str, card: Card) -> None:
        """Apply profile fields that are only available after enrichment."""

        if card_type == "ras":
            self._builders[card_type].apply_target_tso_routing(card)
        elif card_type == "sar":
            self._builders[card_type].apply_feed_result(card)
            self._builders[card_type].apply_feed_tags(card)


def sar_period(scenario_time: datetime) -> tuple[datetime, datetime]:
    """The hour a SAR result is for, shown as 23:00 - 23:59 for scenario 23:30.

    CROSA names an hour by its middle. OpFab counts midnight in both days, so a
    card ending at 24:00 shows up in the next day too: the period ends a minute
    before the next hour.
    """

    hour = scenario_time.replace(minute=0, second=0, microsecond=0)
    return hour, hour + timedelta(minutes=59)


def _as_list(value: Any) -> list:
    """Converted NC data holds one object or a list of them."""

    if value is None:
        return []
    return value if isinstance(value, list) else [value]


def _is_violation(result: dict) -> bool:
    return str(result.get("isViolation")).lower() == "true"


def _has_value(result: dict, key: str) -> bool:
    return result.get(key) not in (None, "")


def _current_violations(results: list) -> list:
    """Current (loading) violations. Voltage results stay in the card but are
    not counted in the summary or the severity, which report current violations only."""

    return [result for result in results if _is_violation(result) and _has_value(result, "valueA")]


def sar_result_text(results: list) -> str:
    """Describe a SAR result's current violations in one feed line.

    '10 violations · max 185% · Latvia 8, Lithuania 2', or 'No violations'.
    The maximum is the highest loading among them.
    """

    violations = _current_violations(results)
    if not violations:
        return "No violations"

    parts = [f"{len(violations)} violation{'s' if len(violations) != 1 else ''}"]

    loadings = []
    for result in violations:
        try:
            loadings.append(float(result.get("value")))
        except (TypeError, ValueError):
            pass
    if loadings:
        parts.append(f"max {round(max(loadings))}%")

    areas: Dict[str, int] = {}
    for result in violations:
        area = str(result.get("AreaName") or "").strip() or "Unknown area"
        areas[area] = areas.get(area, 0) + 1
    parts.append(", ".join(
        f"{area} {count}"
        for area, count in sorted(areas.items(), key=lambda item: (-item[1], item[0]))
    ))

    return " · ".join(parts)


class SarProfileCardBuilder:
    def __init__(self):
        pass

    def build(self, content: str, card_fields: Dict[str, Any]) -> Card:
        # Convert SAR rdfxml to json
        converted = convert_cim_rdf_to_json(
            content,
            root_class=["BaseCasePowerFlowResult", "ContingencyPowerFlowResult"],
            key_mode="local",
        )

        # The incoming startDate is the scenario time, the middle of the hour
        if "startDate" in card_fields:
            card_fields["startDate"], card_fields["endDate"] = sar_period(
                datetime.fromisoformat(card_fields["startDate"])
            )

        # Build card using config and converted data
        card = Card(**config["sar"], **card_fields, data=converted)

        return card

    @staticmethod
    def apply_feed_result(card: Card) -> None:
        """Put the SAR result in the card summary and set the severity from it.

        The feed shows the summary only under the selected card; it is also
        searched by the feed search box and shown in Archives and Logging. The
        severity colour is the part every feed card and the timeline show.
        Runs after enrichment (the area names come from it) and after the
        feed period parameters are set, so it adds to them. The severity
        follows the result, as set in cards.yaml (sar_severity).
        """

        results = _as_list(card.data.get("ContingencyPowerFlowResult"))
        card.summary = {
            **card.summary,
            "parameters": {
                **card.summary.get("parameters", {}),
                "result": sar_result_text(results),
            },
        }
        # Same rule as the feed text: current violations only.
        has_violations = bool(_current_violations(results))
        card.severity = config["sar_severity"][
            "with_violations" if has_violations else "without_violations"
        ]

    @staticmethod
    def apply_feed_tags(card: Card) -> None:
        """Tag a SAR card with its run and business day: ["SAR 1D-00", "2026-12-01"].

        The feed groups cards whose tags are identical (feed.enableGroupedCards),
        so the hourly cards of one run and day show as one entry. Archives and
        Logging filter on the run tag (archive/logging.filters.tags.list in the
        web-ui configuration). The day is the Central European date of the hour.
        Runs after the feed parameters, which hold the run.
        """

        parameters = card.title.get("parameters", {})
        run = f"SAR {parameters.get('timeHorizon')}-{parameters.get('runId')}"
        start = card.startDate if card.startDate.tzinfo else card.startDate.replace(tzinfo=timezone.utc)
        card.tags = [run, start.astimezone(BUSINESS_TIME_ZONE).date().isoformat()]

class RasProfileCardBuilder:
    def __init__(self):
        pass

    def build(self, content: str, card_fields: Dict[str, Any]) -> Card:
        # Convert RAS rdfxml to json
        converted = convert_cim_rdf_to_json(
            content,
            root_class=["RemedialActionSchedule"],
            key_mode="local",
        )

        # Keep static RAS presentation fields beside the native converted data.
        ras_data = {**config["ras"].get("data", {}), **converted}

        # OpFab's native date range must reflect the RAS schedule's own
        # activation window, not the enclosing message's scenario-time header.
        # Source start and end from the same place (FullModel) so they can
        # never disagree with each other or with the summary's {{period}}.
        full_model = converted.get("FullModel", {})
        if isinstance(full_model, list):
            full_model = full_model[0] if full_model else {}
        if isinstance(full_model, dict):
            if full_model.get("startDate"):
                card_fields["startDate"] = full_model["startDate"]
            if full_model.get("endDate"):
                card_fields["endDate"] = full_model["endDate"]

        # Build card using config, runtime fields, and converted data.
        ras_config = {**card_fields, **config["ras"], "data": ras_data}
        card = Card(**ras_config)

        return card

    @staticmethod
    def apply_target_tso_routing(card: Card) -> None:
        """Route one RAS proposal to the schedule's operating TSO and the publisher.

        The current 1D RAS message contract contains one schedule. Supporting
        several schedules is intentionally left to a future builder design.
        """

        schedules = card.data["RemedialActionSchedule"][0]
        target_entity = schedules["RemedialActionOperatorEIC"]
        card.data["targetEntity"] = target_entity
        card.entityRecipients = [card.publisher, target_entity]
        card.entitiesAllowedToRespond = [target_entity]
        card.entitiesRequiredToRespond = [target_entity]
