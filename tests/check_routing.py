import sys
from pathlib import Path
import unittest
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'runtime'))
from routing import observe

def frame(kind, **kwargs):
    return dict(dict(kind=kind,session_id="a",turn_id="one"), **kwargs)

start=frame('SessionStart')
pre=frame('PreModelRequest',sampling_kind="sampling",thread_id="a",request_id="rid")
post=frame('PostModelRequest',status='completed',request_id='rid')
tool=frame('PostToolUse',tool_use_id='exec-one',tool_name='Bash')
prompt=frame('UserPromptSubmit')

def route(*events):
    sessions={}
    stream=[(str(i),e) for i,e in enumerate(events)]
    observe(sessions,stream)
    assert not observe(sessions,stream)
    return sessions.get('a',{})

class Routing(unittest.TestCase):
    def test_native_first_turn(self):
        self.assertEqual(route(start,pre,post,tool)['source'],'desktop_turn')
    def test_prompt(self):
        self.assertEqual(route(prompt,tool)['source'],'prompt')
        self.assertEqual(route(prompt)['state'],'observing')
    def test_no_link_to_other_threads_or_turns(self):
        for different in [dict(turn_id='other'),dict(session_id='b'),dict(thread_id='b'),
                          dict(parent_agent_id='child'),dict(parent_tool_use_id='nested')]:
            with self.subTest(different=different):
                self.assertFalse(route(start,pre,post,{**tool,**different}))
                self.assertEqual(route(prompt,{**tool,**different})['state'],'observing')
    def test_weak_signals(self):
        for seq in [(pre,post,tool),(start,pre,tool),(start,pre,post),(start,pre,post,frame('Stop'),tool),
                    (start,pre,{**post,'status':'failed'},tool),(start,{**pre,'sampling_kind':'other'},post,tool),
                    (start,pre,{**post,'request_id':'diff'},tool),(start,pre,post,frame('PostToolUse'))]:
            self.assertFalse(route(*seq))
    def test_no_session_reopen(self):
        for state in ['running','closed','queued']:
            self.assertFalse(observe({'a':dict(state=state)},enumerate([start,pre,post,tool])))

if __name__=='__main__':unittest.main()
