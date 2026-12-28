import unittest
from pathlib import Path
from dart_core.codex_receipt import reconcile_thread


class Receipts(unittest.TestCase):
    def setUp(self):
        self.pages = {None: {"data":[{"id":"a"}]}}
        self.args = dict(project_id="p",cwd=Path.cwd(),background="payload",expected_reply="ack")
        self.thread = dict(projectId="p",cwd=str(Path.cwd()),ephemeral=False,
            turns=[dict(id="t",status="completed",items=[
                dict(type="userMessage",content=[dict(type="text",text="payload")]),
                dict(type="agentMessage",text="ack")])])

    def rpc(self,method,args):
        if method=="thread/list":
            return self.pages[args.get("cursor")]
        if method=="thread/read":
            return {"thread":dict(self.thread,id=args["threadId"])}
        raise AssertionError("unexpected write")

    def check(self,status,**kw):
        r=reconcile_thread(self.rpc,**self.args,**kw)
        self.assertEqual(r["status"],status)
        self.assertFalse(r["retry_create"])
        self.assertIsNone(r["desktop_visible"])

    def test_binding(self):
        self.check("candidate")
        self.check("candidate",bound_thread="a")
        self.check("confirmed",bound_thread="a",bound_turn="t")
        self.check("conflict",bound_thread="b",bound_turn="t")
        self.check("conflict",bound_thread="a",bound_turn="stale")

    def test_duplicate_or_incomplete_page(self):
        self.pages[None]["nextCursor"]="next"
        self.check("unknown")
        self.pages["next"]={"data":[{"id":"b"}]}
        self.check("conflict")
        self.pages["next"]={"data":[],"nextCursor":"next"}
        self.check("unknown")

    def test_wrong_target(self):
        for change in [dict(projectId="other"),dict(ephemeral=True),dict(cwd="relative")]:
            original=self.thread
            self.thread=dict(original,**change)
            self.check("unknown")
            self.thread=original

    def test_bad_receipt(self):
        turn=self.thread["turns"][0]
        turn["status"]="failed"
        self.check("unknown")
        turn["status"]="completed"
        turn["items"][1]["text"]="wrong"
        self.check("unknown")
        self.pages.clear()
        self.check("unknown")
