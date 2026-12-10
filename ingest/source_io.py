"""Handle Chicago API retries and atomic JSON file writes"""

import json
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry


def build_api_session(token=None):
    session = requests.Session()
    retry = Retry(total=3, backoff_factor=1, status_forcelist=[429, 500, 502, 503, 504],
                  allowed_methods=["GET"])
    session.mount("https://", HTTPAdapter(max_retries=retry))
    if token:
        session.headers["X-App-Token"] = token
    return session


def get_json(session, url, params=None):
    response = session.get(url, params=params, timeout=(10, 90))
    response.raise_for_status()
    return response.json()


def write_json_atomic(path, content, overwrite=False):
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists() and not overwrite:
        raise FileExistsError(path)
    partial = path.with_suffix(path.suffix + ".part")
    partial.write_text(json.dumps(content, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    partial.replace(path)
