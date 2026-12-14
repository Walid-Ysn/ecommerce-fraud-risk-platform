"""Accès aux tables Delta (delta-rs) : écritures idempotentes et sûres."""
import contextlib
import warnings
from datetime import datetime, timezone

import pandas as pd
import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

from common.config import lake_dir

try:
    import fcntl
except ImportError:  # Windows sans Docker : un seul processus à la fois
    fcntl = None

_depth = 0
warnings.filterwarnings("ignore", message="The pyarrow engine")


@contextlib.contextmanager
def lake_lock():
    """Empêche le batch et le chemin temps réel d'écrire en même temps (réentrant)."""
    global _depth
    if fcntl is None or _depth:
        _depth += 1
        try:
            yield
        finally:
            _depth -= 1
        return
    lake_dir().mkdir(parents=True, exist_ok=True)
    with open(lake_dir() / ".lock", "w") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX)
        _depth += 1
        try:
            yield
        finally:
            _depth -= 1
            fcntl.flock(handle, fcntl.LOCK_UN)


def path(table: str) -> str:
    """'silver.transactions_clean' -> <lakehouse>/silver/transactions_clean"""
    layer, name = table.split(".", 1)
    return str(lake_dir() / layer / name)


def exists(table: str) -> bool:
    return DeltaTable.is_deltatable(path(table))


def read(table: str, columns=None, filters=None) -> pd.DataFrame:
    if not exists(table):
        return pd.DataFrame()
    return DeltaTable(path(table)).to_pandas(columns=columns, filters=filters)


def version(table: str) -> int:
    return DeltaTable(path(table)).version() if exists(table) else -1


def _arrow(frame: pd.DataFrame) -> pa.Table:
    table = pa.Table.from_pandas(frame, preserve_index=False)
    # Une colonne entièrement vide est de type "null", refusé par Delta.
    fields = [pa.field(f.name, pa.string()) if pa.types.is_null(f.type) else f
              for f in table.schema]
    return table.cast(pa.schema(fields))


def overwrite(table: str, frame: pd.DataFrame) -> None:
    if frame.empty:
        if exists(table):
            with lake_lock():
                DeltaTable(path(table)).delete()
        return
    with lake_lock():
        write_deltalake(path(table), _arrow(frame), mode="overwrite", schema_mode="overwrite")


def append(table: str, frame: pd.DataFrame) -> None:
    if frame.empty:
        return
    with lake_lock():
        write_deltalake(path(table), _arrow(frame), mode="append", schema_mode="merge")


def upsert(table: str, frame: pd.DataFrame, keys, update: bool = True) -> int:
    """MERGE sur la clé : rejouer le même lot n'ajoute aucune ligne.

    Retourne le nombre de lignes réellement ajoutées.
    """
    keys = [keys] if isinstance(keys, str) else list(keys)
    if frame.empty:
        return 0
    frame = frame.drop_duplicates(keys, keep="last")
    with lake_lock():
        if not exists(table):
            write_deltalake(path(table), _arrow(frame))
            return len(frame)
        merger = DeltaTable(path(table)).merge(
            source=_arrow(frame),
            predicate=" AND ".join(f"t.{k} = s.{k}" for k in keys),
            source_alias="s", target_alias="t")
        if update:
            merger = merger.when_matched_update_all()
        metrics = merger.when_not_matched_insert_all().execute()
        return int(metrics.get("num_target_rows_inserted", 0))


def utcnow() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
