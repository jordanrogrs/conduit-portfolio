# pipelines.date_utils.py
from datetime import date, datetime, timezone


def parse_timestamp(value: str | None) -> datetime | None:
    if not value:
        return None

    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))

    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)

    return dt.astimezone(timezone.utc)


def parse_date(value: str | int | date | dict | None) -> date | None:
    if not value:
        return None

    if isinstance(value, date) and not isinstance(value, datetime):
        return value

    if isinstance(value, dict):
        try:
            return date(
                int(value['year']),
                int(value['month']),
                int(value['day']),
            )
        except KeyError as exc:
            raise ValueError(f"Invalid Google date object, missing {exc}: {value}") from exc

    d = str(value)

    if len(d) == 8 and d.isdigit():
        return date(int(d[:4]), int(d[4:6]), int(d[6:]))

    return date.fromisoformat(d)