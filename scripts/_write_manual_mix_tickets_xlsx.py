#!/usr/bin/env python3
"""Write the four manual mix tickets to one Excel workbook (separate tabs)."""
from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

from openpyxl import Workbook
from openpyxl.styles import Alignment, Border, Font, PatternFill, Side

OUT = (
    Path(__file__).resolve().parents[1]
    / "data"
    / "reports"
    / "manual_mix_tickets_2026-10-31.xlsx"
)

TICKETS = {
    "NBA Ticket 1": {
        "sport": "NBA",
        "label": "best ranks",
        "legs": [
            {
                "leg": 1,
                "player": "Scoot Henderson",
                "team": "POR",
                "opp": "UTA",
                "pick": "Under Rebs+Asts 6.5",
                "side": "UNDER",
                "prop": "Rebs+Asts",
                "line": 6.5,
                "rank": "Under #1",
                "tip": "3:00 PM",
            },
            {
                "leg": 2,
                "player": "Aaron Wiggins",
                "team": "ATL",
                "opp": "NOP",
                "pick": "Under Turnovers 1.5",
                "side": "UNDER",
                "prop": "Turnovers",
                "line": 1.5,
                "rank": "Under #2",
                "tip": "7:00 PM",
            },
            {
                "leg": 3,
                "player": "Jared McCain",
                "team": "OKC",
                "opp": "HOU",
                "pick": "Under Pts+Rebs 17.5",
                "side": "UNDER",
                "prop": "Pts+Rebs",
                "line": 17.5,
                "rank": "Under #4",
                "tip": "8:30 PM",
            },
            {
                "leg": 4,
                "player": "Jarrett Allen",
                "team": "CLE",
                "opp": "MIL",
                "pick": "Over Free Throws Attempted 3.5",
                "side": "OVER",
                "prop": "Free Throws Attempted",
                "line": 3.5,
                "rank": "Over #1",
                "tip": "8:00 PM",
            },
            {
                "leg": 5,
                "player": "De'Andre Hunter",
                "team": "SAC",
                "opp": "MEM",
                "pick": "Over Free Throws Attempted 2.5",
                "side": "OVER",
                "prop": "Free Throws Attempted",
                "line": 2.5,
                "rank": "Over #6",
                "tip": "8:00 PM",
            },
            {
                "leg": 6,
                "player": "Keldon Johnson",
                "team": "SAS",
                "opp": "MIN",
                "pick": "Over Points 9.5",
                "side": "OVER",
                "prop": "Points",
                "line": 9.5,
                "rank": "Over #8",
                "tip": "8:00 PM",
            },
        ],
    },
    "NBA Ticket 2": {
        "sport": "NBA",
        "label": "",
        "legs": [
            {
                "leg": 1,
                "player": "Donovan Clingan",
                "team": "POR",
                "opp": "UTA",
                "pick": "Under Two Pointers Made 3.5",
                "side": "UNDER",
                "prop": "Two Pointers Made",
                "line": 3.5,
                "rank": "Under #3",
                "tip": "3:00 PM",
            },
            {
                "leg": 2,
                "player": "Ajay Mitchell",
                "team": "OKC",
                "opp": "HOU",
                "pick": "Under Pts+Rebs 22.5",
                "side": "UNDER",
                "prop": "Pts+Rebs",
                "line": 22.5,
                "rank": "Under #5",
                "tip": "8:30 PM",
            },
            {
                "leg": 3,
                "player": "Naz Reid",
                "team": "CHA",
                "opp": "PHI",
                "pick": "Under Pts+Rebs 26.5",
                "side": "UNDER",
                "prop": "Pts+Rebs",
                "line": 26.5,
                "rank": "Under #6",
                "tip": "6:00 PM",
            },
            {
                "leg": 4,
                "player": "AJ Green",
                "team": "MIL",
                "opp": "CLE",
                "pick": "Over Points 6.5",
                "side": "OVER",
                "prop": "Points",
                "line": 6.5,
                "rank": "Over #2",
                "tip": "8:00 PM",
            },
            {
                "leg": 5,
                "player": "Zach LaVine",
                "team": "SAC",
                "opp": "MEM",
                "pick": "Over Free Throws Attempted 4.5",
                "side": "OVER",
                "prop": "Free Throws Attempted",
                "line": 4.5,
                "rank": "Over #12",
                "tip": "8:00 PM",
            },
            {
                "leg": 6,
                "player": "Jeremiah Fears",
                "team": "NOP",
                "opp": "ATL",
                "pick": "Over Pts+Asts 16.5",
                "side": "OVER",
                "prop": "Pts+Asts",
                "line": 16.5,
                "rank": "Over #14",
                "tip": "7:00 PM",
            },
        ],
    },
    "CFB Ticket 1": {
        "sport": "CFB",
        "label": "best ranks",
        "legs": [
            {
                "leg": 1,
                "player": "L.J. Phillips Jr.",
                "team": "IOWA",
                "opp": "WIS",
                "pick": "Under Rush+Rec Yds 52.5",
                "side": "UNDER",
                "prop": "Rush+Rec Yds",
                "line": 52.5,
                "rank": "Under #1",
                "tip": "12:00 PM",
            },
            {
                "leg": 2,
                "player": "Jordan Marshall",
                "team": "MICH",
                "opp": "RUTG",
                "pick": "Under Rush+Rec Yds 78.5",
                "side": "UNDER",
                "prop": "Rush+Rec Yds",
                "line": 78.5,
                "rank": "Under #2",
                "tip": "12:30 PM",
            },
            {
                "leg": 3,
                "player": "Jayden Mandal",
                "team": "FRES",
                "opp": "ORST",
                "pick": "Under Pass Yds 221.5",
                "side": "UNDER",
                "prop": "Pass Yds",
                "line": 221.5,
                "rank": "Under #4",
                "tip": "11:00 PM",
            },
            {
                "leg": 4,
                "player": "Noah Fifita",
                "team": "ARIZ",
                "opp": "TTU",
                "pick": "Over Pass TDs 1.5",
                "side": "OVER",
                "prop": "Pass TDs",
                "line": 1.5,
                "rank": "Over #1",
                "tip": "12:00 PM",
            },
            {
                "leg": 5,
                "player": "Hudson Clement",
                "team": "ILL",
                "opp": "MD",
                "pick": "Over Rec Yds 42.5",
                "side": "OVER",
                "prop": "Rec Yds",
                "line": 42.5,
                "rank": "Over #2",
                "tip": "12:00 PM",
            },
            {
                "leg": 6,
                "player": "Drew Mestemaker",
                "team": "OKST",
                "opp": "ISU",
                "pick": "Over Pass Yds 300.5",
                "side": "OVER",
                "prop": "Pass Yds",
                "line": 300.5,
                "rank": "Over #5",
                "tip": "7:00 PM",
            },
        ],
    },
    "CFB Ticket 2": {
        "sport": "CFB",
        "label": "",
        "legs": [
            {
                "leg": 1,
                "player": "Braden Atkinson",
                "team": "ORST",
                "opp": "FRES",
                "pick": "Under Rush Att 4.5",
                "side": "UNDER",
                "prop": "Rush Att",
                "line": 4.5,
                "rank": "Under #3",
                "tip": "11:00 PM",
            },
            {
                "leg": 2,
                "player": "Quintrevion Wisner",
                "team": "FSU",
                "opp": "CLEM",
                "pick": "Under Rush Att 15.5",
                "side": "UNDER",
                "prop": "Rush Att",
                "line": 15.5,
                "rank": "Under #6",
                "tip": "7:00 PM",
            },
            {
                "leg": 3,
                "player": "Bo Jackson",
                "team": "OSU",
                "opp": "USC",
                "pick": "Under Rush Yds 89.5",
                "side": "UNDER",
                "prop": "Rush Yds",
                "line": 89.5,
                "rank": "Under #7",
                "tip": "7:30 PM",
            },
            {
                "leg": 4,
                "player": "Sanfrisco Magee",
                "team": "MSST",
                "opp": "TEX",
                "pick": "Over Rec Yds 27.5",
                "side": "OVER",
                "prop": "Rec Yds",
                "line": 27.5,
                "rank": "Over #3",
                "tip": "7:30 PM",
            },
            {
                "leg": 5,
                "player": "Evan Stewart",
                "team": "ORE",
                "opp": "NW",
                "pick": "Over Rec Yds 52.5",
                "side": "OVER",
                "prop": "Rec Yds",
                "line": 52.5,
                "rank": "Over #8",
                "tip": "3:30 PM",
            },
            {
                "leg": 6,
                "player": "Jake Johnson",
                "team": "AUB",
                "opp": "MISS",
                "pick": "Over Rec Yds 11.5",
                "side": "OVER",
                "prop": "Rec Yds",
                "line": 11.5,
                "rank": "Over #10",
                "tip": "12:45 PM",
            },
        ],
    },
}


def main() -> int:
    OUT.parent.mkdir(parents=True, exist_ok=True)
    wb = Workbook()
    wb.remove(wb.active)

    header_font = Font(bold=True, color="FFFFFF")
    header_fill = PatternFill("solid", fgColor="1F4E79")
    under_fill = PatternFill("solid", fgColor="FCE4D6")
    over_fill = PatternFill("solid", fgColor="E2EFDA")
    thin = Border(
        left=Side(style="thin"),
        right=Side(style="thin"),
        top=Side(style="thin"),
        bottom=Side(style="thin"),
    )
    title_font = Font(bold=True, size=14)
    stamp = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%MZ")

    # Summary first
    ws = wb.create_sheet("Summary", 0)
    ws["A1"] = "Manual mix tickets — 2026-10-31 (one tab per ticket)"
    ws["A1"].font = title_font
    ws["A2"] = f"Built {stamp}. Tabs do not overwrite each other."
    for col, h in enumerate(["Sheet", "Sport", "Legs", "Unders", "Overs"], start=1):
        cell = ws.cell(4, col, h)
        cell.font = header_font
        cell.fill = header_fill
    r = 5
    for name, meta in TICKETS.items():
        unders = sum(1 for leg in meta["legs"] if leg["side"] == "UNDER")
        overs = sum(1 for leg in meta["legs"] if leg["side"] == "OVER")
        ws.cell(r, 1, name)
        ws.cell(r, 2, meta["sport"])
        ws.cell(r, 3, len(meta["legs"]))
        ws.cell(r, 4, unders)
        ws.cell(r, 5, overs)
        r += 1
    ws.column_dimensions["A"].width = 16
    ws.column_dimensions["B"].width = 10

    headers = [
        "Leg",
        "Player",
        "Team",
        "Opp",
        "Side",
        "Prop",
        "Line",
        "Pick",
        "Rank",
        "Tip (ET)",
    ]
    for sheet_name, meta in TICKETS.items():
        ws = wb.create_sheet(sheet_name)
        title = sheet_name
        if meta["label"]:
            title = f"{sheet_name} ({meta['label']})"
        ws["A1"] = title
        ws["A1"].font = title_font
        ws.merge_cells("A1:J1")
        ws["A2"] = (
            f"Sport: {meta['sport']}  |  6 legs (3 Under / 3 Over)  |  "
            f"Distinct players & games  |  Slate 2026-10-31  |  Built {stamp}"
        )
        ws.merge_cells("A2:J2")

        for col, h in enumerate(headers, start=1):
            cell = ws.cell(3, col, h)
            cell.font = header_font
            cell.fill = header_fill
            cell.alignment = Alignment(horizontal="center")
            cell.border = thin

        for row_i, leg in enumerate(meta["legs"], start=4):
            vals = [
                leg["leg"],
                leg["player"],
                leg["team"],
                leg["opp"],
                leg["side"],
                leg["prop"],
                leg["line"],
                leg["pick"],
                leg["rank"],
                leg["tip"],
            ]
            fill = under_fill if leg["side"] == "UNDER" else over_fill
            for col, v in enumerate(vals, start=1):
                cell = ws.cell(row_i, col, v)
                cell.border = thin
                cell.fill = fill
                if col in (1, 7):
                    cell.alignment = Alignment(horizontal="center")

        ws["A11"] = "Notes"
        ws["A11"].font = Font(bold=True)
        ws["A12"] = (
            "3 Unders + 3 Overs. Six different players, six different games. "
            "No leg repeats across the four tickets in this workbook."
        )
        ws.merge_cells("A12:J12")
        ws["A13"] = (
            "Flags, not drops — directional ranks, not confirmed keep gates. "
            "Scrape live N-correct before submit."
        )
        ws.merge_cells("A13:J13")

        widths = {
            "A": 6,
            "B": 22,
            "C": 8,
            "D": 8,
            "E": 8,
            "F": 24,
            "G": 8,
            "H": 36,
            "I": 12,
            "J": 12,
        }
        for col, w in widths.items():
            ws.column_dimensions[col].width = w
        ws.freeze_panes = "A4"

    wb.save(OUT)
    print(f"wrote {OUT}")
    print("tabs:", wb.sheetnames)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
