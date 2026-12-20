"""Join Calls job metadata and bot replies without assuming post order."""
from __future__ import annotations

from datetime import datetime, timezone
import json
import re


def call_timestamp(ms):
    """Format the server timestamp in the export machine's zone, including its offset."""
    if type(ms) is not int or ms <= 0:
        return None
    seconds, millis = divmod(ms, 1000)
    try:
        dt = datetime.fromtimestamp(seconds, timezone.utc).replace(microsecond=millis * 1000)
        return dt.astimezone().isoformat(timespec="milliseconds")
    except (ValueError, OverflowError, OSError):
        return None


def _id(value):
    return value if isinstance(value, str) and re.fullmatch(r"[a-zA-Z0-9_-]+", value) else None


def call_row(post, channel_id):
    props = post.get("props")
    props = props if isinstance(props, dict) else {}
    start, end = props.get("start_at"), props.get("end_at")
    started, ended = call_timestamp(start), call_timestamp(end)
    participants = props.get("participants")
    return {"post_id": post["id"], "channel_id": channel_id, "title": props.get("title"),
            "date": started[:10] if started else None, "started_at": started, "ended_at": ended,
            "duration_seconds": (end - start) / 1000 if started and ended and end >= start else None,
            "participants": list(dict.fromkeys(x for x in participants if _id(x))) if isinstance(participants, list) else None,
            "started_by": post.get("user_id"), "status": props.get("call_status"),
            "recordings": [], "transcriptions": [], "captions": []}


KINDS = {"custom_calls_recording": "recordings", "custom_calls_transcription": "transcriptions"}


class ChannelCalls:
    def __init__(self, channel_id):
        self.channel_id = channel_id
        self.calls = {}
        self.jobs = {}
        self.replies = []

    def observe(self, post, file_ids):
        """Return additional references which aren't normal post attachments."""
        kind = post.get("type")
        if kind != "custom_calls" and kind not in KINDS:
            return []
        props = post.get("props")
        props = props if isinstance(props, dict) else {}
        post_id = post["id"]
        captions = props.get("captions")
        captions = [dict(item) for item in captions if isinstance(item, dict) and _id(item.get("file_id"))] \
            if isinstance(captions, list) else []
        extra = [c["file_id"] for c in captions]
        if kind == "custom_calls":
            row = self.calls[post_id] = call_row(post, self.channel_id)
            row["captions"].extend(captions)
            for group in ("recordings", "transcriptions"):
                jobs = props.get(group)
                if not isinstance(jobs, dict):
                    continue
                for job_id, job in jobs.items():
                    if not isinstance(job, dict):
                        continue
                    linked = _id(job.get("post_id"))
                    item = {"job_id": job_id, "post_id": linked, "file_id": None}
                    if linked:
                        self.jobs[linked] = post_id
                    if group == "transcriptions":
                        item["recording_id"] = _id(job.get("rec_id"))
                    else:
                        item["transcription_id"] = _id(job.get("tr_id"))
                    file_id = _id(job.get("file_id"))
                    if file_id:
                        extra.append(file_id)
                        if group == "transcriptions":
                            # Calls stores the VTT on the parent job and the TXT on the bot post.
                            row["captions"].append({"file_id": file_id, "post_id": linked})
                        else:
                            item["file_id"] = file_id
                    row[group].append(item)
        else:
            group = KINDS[kind]
            self.replies.append((post_id, _id(props.get("call_post_id")), _id(post.get("root_id")),
                                 group, _id(props.get(group[:-1] + "_id")), file_ids, captions))
        return [key for key in dict.fromkeys(extra) if key not in file_ids]

    def rows(self):
        unmatched = {}
        for post_id, parent, root, group, job_id, files, captions in self.replies:
            # A call can itself be a reply to an unrelated thread.
            row = next((self.calls[k] for k in (parent, self.jobs.get(post_id), root) if k in self.calls), None)
            if row is None:
                # A bot reply proves the asset exists, not the identity or date of a missing call.
                ref = parent or self.jobs.get(post_id)
                row = unmatched.setdefault((ref, None if ref else post_id), {
                    **call_row({"id": ref}, self.channel_id), "unmatched": True,
                    "reply_root_id": root, "status": "missing_call_post"})
            jobs = row[group]
            for file_id in files or [None]:
                item = next((j for j in jobs if (j["post_id"] == post_id or job_id and j["job_id"] == job_id)
                             and (not file_id or j["file_id"] in (None, file_id))), None)
                if item is None:
                    jobs.append({"post_id": post_id, "job_id": job_id, "file_id": file_id})
                else:
                    item["post_id"] = post_id
                    item["file_id"] = file_id or item["file_id"]
            row["captions"].extend(dict(c, post_id=post_id) for c in captions)
        yield from self._deduplicate(self.calls.values())
        yield from self._deduplicate(unmatched.values())

    @staticmethod
    def _deduplicate(rows):
        for row in rows:
            unique = {}
            for caption in row["captions"]:
                unique.setdefault(caption["file_id"], {}).update(caption)
            row["captions"] = list(unique.values())
            yield row


def write_index(archive, spool, paths, denied):
    count = 0
    with archive.open("calls.jsonl", "w", force_zip64=True) as out, spool.open(encoding="utf-8") as src:
        for line in src:
            row = json.loads(line)
            for group in ("recordings", "transcriptions", "captions"):
                for item in row[group]:
                    key = item["file_id"]
                    item["archive_path"] = paths.get(key)
                    item["status"] = ("saved" if key in paths else "unavailable" if key in denied else
                                      "not_requested" if key else "no_file")
            out.write((json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n").encode())
            count += not row.get("unmatched")
    return count
