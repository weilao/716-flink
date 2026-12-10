import unittest
import time
from hardware import Placements, VERTICES


class PlacementTest(unittest.TestCase):
    def setUp(self):
        self.signals=[]
        self.monitor=Placements("job","",stop_tm=self.signals.append)
        self.registered={"detector-76":0,"detector-77":1,"decoder-3":0}
        self.tasks={"detector":("detector-76",0,"RUNNING"),"decoder":("decoder-3",0,"RUNNING")}
        def read(path):
            if path.endswith("taskmanagers"):
                return {"taskmanagers":[{"id":r,"freeSlots":free} for r,free in self.registered.items()]}
            if path=="/jobs/job":
                return {"state":"RUNNING","vertices":[{"name":v,"id":k} for k,v in VERTICES.items()]}
            role,attempt,status=self.tasks[path.split("/")[-1]]
            return {"subtasks":[{"taskmanager-id":role,"attempt":attempt,"status":status,"subtask":0,"start-time":42}]}
        self.monitor.read=read
        self.monitor.poll()

    def test_a6000_waits_for_capacity_and_registration(self):
        self.monitor.gpu_monitor=True
        self.monitor.gpu_at=time.monotonic()
        self.monitor.gpus["decoder-5"]={"freeMiB":8019,"totalMiB":49140,"eligible":False}
        self.monitor.gpus["decoder-4"]={"freeMiB":46521,"totalMiB":49140,"eligible":True}
        self.monitor.poll()
        self.assertEqual(self.monitor.card("decoder-5")["state"],"waiting_memory")
        self.assertEqual(self.monitor.card("decoder-4")["state"],"admitting")
        self.registered["decoder-4"]=1
        self.monitor.poll()
        self.assertEqual(self.monitor.card("decoder-4")["state"],"standby")
        self.assertEqual(self.monitor.card("decoder-5")["state"],"waiting_memory")
        self.monitor.gpus["decoder-5"].update(freeMiB=44000,eligible=True)
        self.monitor.poll()
        self.assertEqual(self.monitor.card("decoder-5")["state"],"admitting")
        self.registered["decoder-5"]=1
        self.monitor.poll()
        self.assertEqual(self.monitor.card("decoder-5")["state"],"standby")

    def test_real_migration(self):
        self.monitor.stop("detector-76","job",0,42)
        self.assertEqual(self.signals,["detector-76"])
        with self.assertRaises(ValueError):
            self.monitor.stop("detector-76","job",0,42)
        del self.registered["detector-76"]
        self.tasks["detector"]=("detector-77",1,"INITIALIZING")
        self.monitor.poll()
        self.assertEqual(self.monitor.card("detector-76")["state"],"offline")
        self.assertEqual(self.monitor.card("detector-77")["state"],"initializing")
        self.tasks["detector"]=("detector-77",1,"RUNNING")
        self.monitor.poll()
        self.assertEqual(self.monitor.card("detector-77")["state"],"running")
        self.assertEqual(self.monitor.card("decoder-3")["tasks"][0]["attempt"],0)
        self.assertIn("detector-77 #1",self.monitor.snapshot()["events"][0]["message"])

    def test_control_fencing(self):
        for args in [("detector-76","other",0,42),("detector-76","job",1,42),("detector-76","job",0,43),
                     ("decoder-3","job",0,42),("detector-77","job",0,42)]:
            with self.assertRaises(ValueError):
                self.monitor.stop(*args)
        self.monitor.read=lambda _: (_ for _ in ()).throw(TimeoutError())
        self.assertFalse(self.monitor.poll()["fresh"])
        self.assertEqual(self.monitor.card("detector-76")["state"],"unknown")
        self.assertEqual(self.signals,[])


if __name__=="__main__":
    unittest.main()
