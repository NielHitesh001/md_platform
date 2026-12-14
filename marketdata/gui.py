"""Small desktop UI for importing, previewing, and exporting market data."""

from __future__ import annotations

import json
import math
import tkinter as tk
from datetime import date, datetime
from pathlib import Path
from tkinter import filedialog, messagebox, ttk
from typing import Any

import polars as pl

from marketdata.adapters import CSV_TABLE_SPECS, CsvAdapter
from marketdata.config import MarketDataConfig
from marketdata.ingest import ingest_result
from marketdata.schema import PUBLIC_TABLES
from marketdata.store import MarketDataStore

TABLE_FILTER_FIELDS: dict[str, tuple[str, ...]] = {
    "securities": ("security_id", "ticker", "exchange"),
    "prices_daily": ("security_id",),
    "prices_daily_aggregated": ("security_id", "date"),
    "corporate_actions": ("security_id", "action_type"),
    "index_membership": ("index_id", "security_id"),
    "fundamentals": ("security_id", "metric"),
    "macro_series": ("series_id",),
    "marketdata_events": ("source_object_key", "instrument_id", "venue_seq"),
    "quality_log": ("table_name", "rule_name"),
}

TABLE_ORDER: dict[str, str] = {
    "securities": "ticker",
    "prices_daily": '"date" DESC, security_id',
    "prices_daily_aggregated": '"date" DESC, security_id',
    "corporate_actions": "ex_date DESC, security_id",
    "index_membership": "start_date DESC, index_id, security_id",
    "fundamentals": "filed_at DESC, security_id, metric",
    "macro_series": "observation_date DESC, series_id",
    "marketdata_events": "ingested_at DESC, source_object_key, event_index",
    "quality_log": "logged_at DESC, table_name, rule_name",
}


def _json_safe(value: Any) -> Any:
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, float) and not math.isfinite(value):
        return None
    return value


def records_to_jsonl(records: list[dict[str, Any]]) -> str:
    """Return compact, one-record-per-line JSON suitable for model ingestion."""
    return "\n".join(
        json.dumps(
            {key: _json_safe(value) for key, value in record.items()},
            ensure_ascii=False,
            allow_nan=False,
            separators=(",", ":"),
        )
        for record in records
    )


class MarketDataApp:
    def __init__(self, root: tk.Tk, db_path: Path | None = None) -> None:
        self.root = root
        self.root.title("Market Data | Input & Output")
        self.root.geometry("1180x780")
        self.root.minsize(920, 620)

        self.db_path = tk.StringVar(value=str(db_path or MarketDataConfig().db_path))
        self.csv_path = tk.StringVar()
        self.input_table = tk.StringVar(value="prices_daily")
        self.output_table = tk.StringVar(value="prices_daily")
        self.filter_field = tk.StringVar(value="security_id")
        self.filter_value = tk.StringVar()
        self.row_limit = tk.IntVar(value=500)
        self.status = tk.StringVar(value="Choose an input file or load results from your database.")
        self.dataframe = pl.DataFrame()
        self.records: list[dict[str, Any]] = []

        self._configure_style()
        self._build_layout()
        self._refresh_filter_fields()

    def _configure_style(self) -> None:
        style = ttk.Style(self.root)
        if "clam" in style.theme_names():
            style.theme_use("clam")
        style.configure("Title.TLabel", font=("TkDefaultFont", 18, "bold"))
        style.configure("Subtitle.TLabel", foreground="#536174")
        style.configure("Action.TButton", padding=(12, 7))
        style.configure("Treeview", rowheight=26)
        style.configure("Treeview.Heading", font=("TkDefaultFont", 9, "bold"))

    def _build_layout(self) -> None:
        shell = ttk.Frame(self.root, padding=18)
        shell.pack(fill="both", expand=True)

        header = ttk.Frame(shell)
        header.pack(fill="x", pady=(0, 14))
        ttk.Label(header, text="Market Data", style="Title.TLabel").pack(anchor="w")
        ttk.Label(
            header,
            text="Import cleanly. Inspect results. Export model-ready records.",
            style="Subtitle.TLabel",
        ).pack(anchor="w", pady=(2, 10))

        db_row = ttk.Frame(header)
        db_row.pack(fill="x")
        ttk.Label(db_row, text="Database").pack(side="left", padx=(0, 8))
        ttk.Entry(db_row, textvariable=self.db_path).pack(side="left", fill="x", expand=True)
        ttk.Button(db_row, text="Choose…", command=self._choose_database).pack(
            side="left", padx=(8, 0)
        )

        input_box = ttk.LabelFrame(shell, text="Input", padding=12)
        input_box.pack(fill="x", pady=(0, 12))
        file_row = ttk.Frame(input_box)
        file_row.pack(fill="x")
        ttk.Label(file_row, text="CSV file").pack(side="left", padx=(0, 8))
        ttk.Entry(file_row, textvariable=self.csv_path).pack(side="left", fill="x", expand=True)
        ttk.Button(file_row, text="Browse…", command=self._choose_csv).pack(
            side="left", padx=(8, 0)
        )

        import_row = ttk.Frame(input_box)
        import_row.pack(fill="x", pady=(10, 0))
        ttk.Label(import_row, text="Target table").pack(side="left", padx=(0, 8))
        ttk.Combobox(
            import_row,
            textvariable=self.input_table,
            values=tuple(CSV_TABLE_SPECS),
            state="readonly",
            width=24,
        ).pack(side="left")
        ttk.Button(
            import_row,
            text="Import CSV",
            style="Action.TButton",
            command=self._import_csv,
        ).pack(side="left", padx=(10, 0))
        ttk.Label(
            import_row,
            text="Headers and dates are checked by the existing CSV adapter.",
            style="Subtitle.TLabel",
        ).pack(side="left", padx=(12, 0))

        output_box = ttk.LabelFrame(shell, text="Output", padding=12)
        output_box.pack(fill="both", expand=True)

        controls = ttk.Frame(output_box)
        controls.pack(fill="x", pady=(0, 10))
        ttk.Label(controls, text="Table").pack(side="left", padx=(0, 6))
        table_combo = ttk.Combobox(
            controls,
            textvariable=self.output_table,
            values=PUBLIC_TABLES,
            state="readonly",
            width=20,
        )
        table_combo.pack(side="left")
        table_combo.bind("<<ComboboxSelected>>", lambda _event: self._refresh_filter_fields())

        ttk.Label(controls, text="Filter field").pack(side="left", padx=(14, 6))
        self.filter_combo = ttk.Combobox(
            controls,
            textvariable=self.filter_field,
            state="readonly",
            width=17,
        )
        self.filter_combo.pack(side="left")
        ttk.Entry(controls, textvariable=self.filter_value, width=18).pack(
            side="left", padx=(6, 12)
        )
        ttk.Label(controls, text="Rows").pack(side="left")
        ttk.Spinbox(controls, from_=1, to=5000, textvariable=self.row_limit, width=7).pack(
            side="left", padx=(6, 12)
        )
        ttk.Button(
            controls, text="Load results", style="Action.TButton", command=self._load_results
        ).pack(side="left")

        actions = ttk.Frame(output_box)
        actions.pack(fill="x", pady=(0, 8))
        ttk.Button(actions, text="Copy JSONL", command=self._copy_jsonl).pack(side="left")
        ttk.Button(actions, text="Save JSONL…", command=self._save_jsonl).pack(
            side="left", padx=(8, 0)
        )
        ttk.Button(actions, text="Save CSV…", command=self._save_csv).pack(side="left", padx=(8, 0))
        self.result_count = ttk.Label(actions, text="No results loaded", style="Subtitle.TLabel")
        self.result_count.pack(side="right")

        table_frame = ttk.Frame(output_box)
        table_frame.pack(fill="both", expand=True)
        self.tree = ttk.Treeview(table_frame, show="headings", selectmode="browse")
        y_scroll = ttk.Scrollbar(table_frame, orient="vertical", command=self.tree.yview)
        x_scroll = ttk.Scrollbar(table_frame, orient="horizontal", command=self.tree.xview)
        self.tree.configure(yscrollcommand=y_scroll.set, xscrollcommand=x_scroll.set)
        self.tree.grid(row=0, column=0, sticky="nsew")
        y_scroll.grid(row=0, column=1, sticky="ns")
        x_scroll.grid(row=1, column=0, sticky="ew")
        table_frame.rowconfigure(0, weight=1)
        table_frame.columnconfigure(0, weight=1)

        preview_box = ttk.LabelFrame(output_box, text="Model-ready JSONL preview", padding=8)
        preview_box.pack(fill="x", pady=(10, 0))
        self.preview = tk.Text(preview_box, height=5, wrap="none", font=("TkFixedFont", 9))
        preview_scroll = ttk.Scrollbar(preview_box, orient="vertical", command=self.preview.yview)
        self.preview.configure(yscrollcommand=preview_scroll.set, state="disabled")
        self.preview.pack(side="left", fill="both", expand=True)
        preview_scroll.pack(side="right", fill="y")

        ttk.Label(shell, textvariable=self.status, anchor="w", style="Subtitle.TLabel").pack(
            fill="x", pady=(10, 0)
        )

    def _choose_database(self) -> None:
        selected = filedialog.asksaveasfilename(
            title="Choose or create a DuckDB database",
            defaultextension=".duckdb",
            filetypes=(("DuckDB database", "*.duckdb"), ("All files", "*")),
            initialfile=Path(self.db_path.get()).name,
        )
        if selected:
            self.db_path.set(selected)

    def _choose_csv(self) -> None:
        selected = filedialog.askopenfilename(
            title="Choose a CSV input file",
            filetypes=(("CSV files", "*.csv"), ("All files", "*")),
        )
        if selected:
            self.csv_path.set(selected)

    def _import_csv(self) -> None:
        path = Path(self.csv_path.get().strip())
        if not path.is_file():
            messagebox.showerror("Input file required", "Choose an existing CSV file first.")
            return
        database = self.db_path.get().strip()
        if not database:
            messagebox.showerror("Database path required", "Choose a DuckDB database path first.")
            return
        try:
            config = MarketDataConfig(db_path=Path(database))
            with MarketDataStore(config=config) as store:
                store.init_schema()
                result = CsvAdapter().fetch(path, table_name=self.input_table.get())
                summary = ingest_result(
                    store,
                    result,
                    parquet_dir=config.parquet_dir,
                    partition=path.stem,
                )
            self.output_table.set(summary.table_name)
            self.filter_value.set("")
            self._refresh_filter_fields()
            self._load_results()
            self.status.set(
                f"Imported {summary.rows_upserted} rows into {summary.table_name}; "
                f"{summary.issues_logged} quality issue(s) logged."
            )
        except Exception as exc:
            messagebox.showerror("Import failed", str(exc))

    def _refresh_filter_fields(self) -> None:
        fields = TABLE_FILTER_FIELDS.get(self.output_table.get(), ())
        self.filter_combo.configure(values=fields)
        if fields and self.filter_field.get() not in fields:
            self.filter_field.set(fields[0])

    def _load_results(self) -> None:
        table = self.output_table.get()
        if table not in PUBLIC_TABLES:
            messagebox.showerror("Choose a table", "Select a supported output table.")
            return
        database = self.db_path.get().strip()
        if not database:
            messagebox.showerror("Database path required", "Choose a DuckDB database path first.")
            return
        try:
            limit = max(1, min(5000, int(self.row_limit.get())))
            sql = f'SELECT * FROM "{table}"'
            params: list[str] = []
            filter_value = self.filter_value.get().strip()
            if filter_value:
                fields = TABLE_FILTER_FIELDS[table]
                field = self.filter_field.get()
                if field not in fields:
                    raise ValueError("Select a valid filter field for this table.")
                sql += f' WHERE CAST("{field}" AS VARCHAR) ILIKE ?'
                params.append(f"%{filter_value}%")
            sql += f" ORDER BY {TABLE_ORDER[table]} LIMIT {limit}"
            config = MarketDataConfig(db_path=Path(database))
            with MarketDataStore(config=config) as store:
                store.init_schema()
                self.dataframe = store.query_pl(sql, params)
            self.records = self.dataframe.to_dicts()
            self._show_results()
            self.status.set(f"Loaded {len(self.records)} rows from {table}.")
        except Exception as exc:
            messagebox.showerror("Could not load results", str(exc))

    def _show_results(self) -> None:
        columns = list(self.dataframe.columns)
        self.tree.delete(*self.tree.get_children())
        self.tree.configure(columns=columns)
        for column in columns:
            self.tree.heading(column, text=column)
            self.tree.column(column, width=max(110, min(220, len(column) * 10)), stretch=True)
        for record in self.records:
            self.tree.insert(
                "",
                "end",
                values=[self._display_value(record.get(column)) for column in columns],
            )

        self.result_count.configure(text=f"{len(self.records):,} row(s)")
        lines = records_to_jsonl(self.records).splitlines()
        preview = "\n".join(lines[:20])
        if len(lines) > 20:
            preview += f"\n… {len(lines) - 20:,} more row(s) available in the export."
        self.preview.configure(state="normal")
        self.preview.delete("1.0", "end")
        self.preview.insert("1.0", preview)
        self.preview.configure(state="disabled")

    @staticmethod
    def _display_value(value: Any) -> str:
        safe = _json_safe(value)
        return "" if safe is None else str(safe)

    def _copy_jsonl(self) -> None:
        if not self.records:
            messagebox.showinfo("No output", "Load results before copying JSONL.")
            return
        output = records_to_jsonl(self.records)
        self.root.clipboard_clear()
        self.root.clipboard_append(output)
        self.status.set(f"Copied {len(self.records):,} JSONL row(s) to the clipboard.")

    def _save_jsonl(self) -> None:
        if not self.records:
            messagebox.showinfo("No output", "Load results before saving JSONL.")
            return
        path = filedialog.asksaveasfilename(
            title="Save model-ready JSON Lines",
            defaultextension=".jsonl",
            initialfile=f"{self.output_table.get()}_export.jsonl",
            filetypes=(("JSON Lines", "*.jsonl"), ("All files", "*")),
        )
        if path:
            Path(path).write_text(records_to_jsonl(self.records) + "\n", encoding="utf-8")
            self.status.set(f"Saved {len(self.records):,} JSONL row(s) to {path}.")

    def _save_csv(self) -> None:
        if self.dataframe.is_empty():
            messagebox.showinfo("No output", "Load results before saving CSV.")
            return
        path = filedialog.asksaveasfilename(
            title="Save filtered results as CSV",
            defaultextension=".csv",
            initialfile=f"{self.output_table.get()}_export.csv",
            filetypes=(("CSV files", "*.csv"), ("All files", "*")),
        )
        if path:
            self.dataframe.write_csv(path)
            self.status.set(f"Saved {len(self.records):,} CSV row(s) to {path}.")


def main() -> None:
    root = tk.Tk()
    MarketDataApp(root)
    root.mainloop()


if __name__ == "__main__":
    main()
