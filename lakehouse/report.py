"""Сверка витрины заказов с raw через опубликованный порт Trino."""

import argparse
import csv
import io
import sys
from contextlib import closing
from datetime import datetime
from pathlib import Path
from tempfile import NamedTemporaryFile

try:
    from trino.dbapi import connect
    from trino.exceptions import Error
except ImportError:
    sys.exit("Установи клиент в своём Python-окружении: python3 -m pip install trino")

ROOT = Path(__file__).resolve().parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=8195, help="порт Trino на компьютере")
    args = parser.parse_args()

    # В report.sql два самостоятельных SELECT. Каждый заканчивается точкой с запятой.
    sql = (ROOT / "sql/report.sql").read_text(encoding="utf-8")
    statements = [part.strip() for part in sql.split(";") if part.strip()]
    if len(statements) != 2:
        sys.exit("В sql/report.sql ожидаются два запроса: сверка по дням и итоги.")

    print(f"Подключение к Trino на localhost:{args.port}", flush=True)
    buffer = io.StringIO()
    writer = csv.writer(buffer, delimiter="\t", lineterminator="\n")
    with closing(connect(host="localhost", port=args.port, user="student", request_timeout=30)) as conn:
        for label, statement in zip(("Сверка по дням", "Итоги за период"), statements):
            print(label, flush=True)
            with closing(conn.cursor()) as cursor:
                cursor.execute(statement)
                rows = cursor.fetchall()
                writer.writerow([column[0] for column in cursor.description])
                for row in rows:
                    writer.writerow(str(v).lower() if isinstance(v, bool) else v for v in row)
            if label == "Сверка по дням":
                mismatches = [str(row[0]) for row in rows if not row[-1]]
                days = len(rows)
                print(f"  Совпало с raw: {days - len(mismatches)} из {days} дней (ожидается 133).")
                if mismatches:
                    print("  Расхождения за даты:", ", ".join(mismatches))
            else:
                first, last, orders, confirmed, revenue, items, customers, products, calendar = rows[0]
                print(f"  {first} — {last}: заказов {orders}, подтверждено {confirmed}, выручка {revenue}.")
                print(f"  Позиций {items}, клиентов {customers}, товаров {products}, дней календаря {calendar}.")

    previous = max(ROOT.glob("report_[0-9]*.tsv"), default=None)

    with NamedTemporaryFile(dir=ROOT, delete=False) as temp:
        temp.write(buffer.getvalue().encode("utf-8"))
    temp_path = Path(temp.name)
    try:
        while True:
            stamp = datetime.now().strftime("%Y-%m-%d_%H-%M-%S_%f")
            output = ROOT / f"report_{stamp}.tsv"
            try:
                output.hardlink_to(temp_path)
                break
            except FileExistsError:
                continue
    finally:
        temp_path.unlink()
    print(f"Отчёт сохранён: {output}")
    if previous is not None:
        if previous.read_bytes() != output.read_bytes():
            sys.exit(f"Отчёт отличается от предыдущего: {previous.name}")
        print(f"Отчёт совпадает с предыдущим: {previous.name}")
    if days != 133 or mismatches:
        sys.exit("Сверка по дням требует проверки.")


if __name__ == "__main__":
    try:
        main()
    except (OSError, Error) as error:
        sys.exit(f"Ошибка формирования отчёта: {error}")
