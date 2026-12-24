from datetime import date
from io import BytesIO
from unicodedata import category, normalize

import xlsxwriter

from services.ofs_technician_schedule_service import SCHEDULE_DIVISIONS


WEEKDAYS = ("Seg", "Ter", "Qua", "Qui", "Sex", "Sáb", "Dom")


def _fold(value):
    return "".join(char for char in normalize("NFD", value) if not category(char).startswith("M")).lower()


def _hours(shift):
    start, end = shift["start"], shift["end"]
    overnight = " (+1 dia)" if end < start else ""
    return f"{start}–{end}{overnight}"


def _day_text(day):
    day = day or {}
    regular, on_call = day.get("regular") or {}, day.get("on_call") or {}
    regular_status, on_call_status = regular.get("status"), on_call.get("status")
    lines = []
    if regular_status == "working":
        lines.append(_hours(regular))
    elif regular_status == "off":
        lines.append("Não trabalha")
    elif regular_status == "unknown":
        lines.append("Horário indefinido")
    if on_call_status == "working":
        lines.append(f"Plantão {_hours(on_call)}")
    elif on_call_status == "unknown":
        lines.append("Plantão indefinido")
    return "\n".join(lines) or ("Sem plantão" if on_call_status == "off" else "Sem registro")


def export_schedule(data, *, division="", area="", bucket="", search=""):
    keyword = _fold(search.strip())
    technicians = [tech for tech in data["technicians"] if (
        (not division or tech["division"] == division)
        and (not area or tech["area"] == area)
        and (not bucket or (tech["bucket_id"] or "unassigned") == bucket)
        and (not keyword or keyword in _fold(f"{tech['name']} {tech['id']}"))
    )]
    if not technicians:
        return None
    technicians.sort(key=lambda tech: (_fold(tech["name"]), _fold(tech["id"])))

    output = BytesIO()
    dates = [date.fromisoformat(day) for day in data["dates"]]
    with xlsxwriter.Workbook(output, {"in_memory": True, "strings_to_formulas": False, "strings_to_urls": False}) as workbook:
        sheet = workbook.add_worksheet("Escala mensal" if len(dates) > 7 else "Escala semanal")
        header_format = workbook.add_format({"bold": True, "bg_color": "#E8F1FA", "valign": "vcenter"})
        row_format = workbook.add_format({"text_wrap": True, "valign": "vcenter"})
        headers = ["Técnico", "ID do técnico", "Área", "Bucket", "Operação"]
        headers.extend(f"{WEEKDAYS[day.weekday()]} {day:%d/%m/%Y}" for day in dates)
        sheet.write_row(0, 0, headers, header_format)
        sheet.set_row(0, 22)
        sheet.set_column(0, 0, 33)
        sheet.set_column(1, 1, 16)
        sheet.set_column(2, 3, 26)
        sheet.set_column(4, 4, 19)
        sheet.set_column(5, len(headers) - 1, 31)
        for index, tech in enumerate(technicians, start=1):
            days = (["Indisponível no OFS"] * len(dates) if tech.get("calendar_unavailable")
                    else list(map(_day_text, tech["days"])))
            sheet.write_row(index, 0, [tech["name"], tech["id"], tech["area"], tech["bucket"], SCHEDULE_DIVISIONS[tech["division"]],
                                       *days], row_format)
        sheet.autofilter(0, 0, len(technicians), len(headers) - 1)
        sheet.freeze_panes(1, 2)
    output.seek(0)
    return output
