"""Q03-12 scorer and compositor marker controls."""
import io
import unittest

from PIL import Image

from desk_browser import assess, decode


def pair():
    return dict(python=[dict(id=1, receive=1, apply=2)],
                browser=dict(visibility=[[0, "visible"]], errors=[],
                             events=[dict(id=1, receive=1, apply=2, animationFrame=3)]),
                frames={"1": dict(displayed=4)})


class Display(unittest.TestCase):
    def test_matched(self):
        self.assertEqual(assess(pair(), 1), [])

    def test_wrong_id(self):
        p = pair()
        p["python"][0]["id"] = 2
        self.assertIn("python identity", assess(p, 1))

    def test_hidden_even_if_later_visible(self):
        p = pair()
        p["browser"]["visibility"].extend([[1, "hidden"], [2, "visible"]])
        self.assertIn("hidden tab", assess(p, 1))

    def test_callback_alone_does_not_prove_display(self):
        p = pair()
        p["frames"].clear()
        self.assertIn("missing frame 1", assess(p, 1))

    def test_clock_reversal(self):
        p = pair()
        p["frames"]["1"]["displayed"] = 2
        self.assertIn("frame clock 1", assess(p, 1))

    def test_marker(self):
        for word, expected in [(0xa578, 120), (0x0078, None), (0xa501, 1)]:
            img = Image.new("L", (192, 24), 255)
            for bit in range(16):
                if word & (1 << bit):
                    img.paste(0, (bit * 12, 0, bit * 12 + 12, 24))
            buf = io.BytesIO()
            img.save(buf, format="PNG")
            self.assertEqual(decode(buf.getvalue()), expected)


if __name__ == "__main__":
    unittest.main()
