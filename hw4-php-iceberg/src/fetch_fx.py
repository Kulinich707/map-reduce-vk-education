import argparse
import csv
from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import urlopen
from xml.etree import ElementTree

BASE = "https://www.cbr.ru/scripts/XML_dynamic.asp"
CBR_IDS = {"BYN": "R01090B", "EUR": "R01239", "KZT": "R01335", "USD": "R01235", "UZS": "R01717"}


def fetch(start, end, target, xml_dir=None):
    with target.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(("currency", "calendar_date", "rate_date", "nominal", "value_rub"))
        for code, cbr_id in sorted(CBR_IDS.items()):
            params = urlencode({
                "date_req1": (start - timedelta(days=14)).strftime("%d/%m/%Y"),
                "date_req2": end.strftime("%d/%m/%Y"),
                "VAL_NM_RQ": cbr_id,
            })
            if xml_dir is None:
                with urlopen(f"{BASE}?{params}", timeout=45) as response:
                    root = ElementTree.fromstring(response.read())
            else:
                root = ElementTree.parse(xml_dir / f"{code}.xml").getroot()
            rates = {
                datetime.strptime(record.attrib["Date"], "%d.%m.%Y").date(): (
                    int(record.findtext("Nominal")), Decimal(record.findtext("Value").replace(",", "."))
                )
                for record in root.findall("Record")
            }
            effective = max(d for d in rates if d <= start)
            for offset in range((end - start).days + 1):
                day = start + timedelta(days=offset)
                if day in rates:
                    effective = day
                writer.writerow((code, day, effective, *rates[effective]))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("target", type=Path)
    parser.add_argument("--start", type=date.fromisoformat, default=date(2023, 12, 15))
    parser.add_argument("--end", type=date.fromisoformat, default=date(2024, 9, 15))
    parser.add_argument("--xml-dir", type=Path)
    args = parser.parse_args()
    fetch(args.start, args.end, args.target, args.xml_dir)
