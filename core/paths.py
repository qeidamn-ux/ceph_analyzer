"""Percorsi predefiniti condivisi da analyzer e analisi storica.

In un checkout sorgente (o installazione editable) i dati vivono in
``<progetto>/data``, accanto a ``collect.sh``. Un pacchetto installato con
pip non ha ``collect.sh`` accanto ai moduli: in quel caso i default sono
relativi alla directory corrente, non a ``site-packages``.
"""

import os

DATA_ROOT_ENV = "CEPH_ANALYZER_DATA_ROOT"


def _project_dir():
    # core/paths.py -> core -> radice del progetto/site-packages
    return os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def is_source_checkout():
    return os.path.isfile(os.path.join(_project_dir(), "collect.sh"))


def data_root():
    override = os.environ.get(DATA_ROOT_ENV)
    if override:
        return os.path.abspath(os.path.expanduser(override))
    if is_source_checkout():
        return os.path.join(_project_dir(), "data")
    return os.path.join(os.getcwd(), "data")


def default_data_dir():
    return os.path.join(data_root(), "latest_run")


def default_history_dir():
    return os.path.join(data_root(), "history")


def default_export_file():
    return os.path.join(os.getcwd(), "history_metrics.csv")
