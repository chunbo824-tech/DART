import sys,os,tempfile,unittest
from pathlib import Path
from types import SimpleNamespace
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"runtime"))
from postmaster import check_postmaster

@unittest.skipUnless(os.name=="nt","Windows only")
class RecoveryChecks(unittest.TestCase):
    def setUp(self):
        temp=tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.db=Path(temp.name)
        self.file=self.db/"postmaster.pid"
    def status(self,code):
        return check_postmaster(self.db,self.db,lambda *a,**k:SimpleNamespace(returncode=code))
    def test_missing(self):
        self.assertFalse(self.status(0))
    def test_unknown_or_live(self):
        self.file.write_text(f"{os.getpid()}\n{self.db}\n1\n5432\n",encoding="utf8")
        for code in [0,1,3,4]:
            with self.assertRaises(RuntimeError): self.status(code)
            self.assertTrue(self.file.exists())
    def test_mismatch(self):
        for raw in ["",f"1\n{self.db.parent}\n1\n5432\n","bad\nx\n0\n0\n"]:
            self.file.write_text(raw,encoding="utf8")
            with self.assertRaisesRegex(RuntimeError,"PG_IDENTITY"):self.status(3)
            self.assertTrue(self.file.exists())
    def test_dead(self):
        self.file.write_text(f"99999999\n{self.db}\n1\n5432\n",encoding="utf8")
        self.assertTrue(self.status(3))
        self.assertTrue(self.file.exists())
if __name__=="__main__":unittest.main()
