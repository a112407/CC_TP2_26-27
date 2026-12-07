import sys, unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))
from dedup import BoundedSet


class BoundedSetTests(unittest.TestCase):
    def test_detecta_duplicado(self):
        s = BoundedSet(10)
        self.assertTrue(s.add_new(5))
        self.assertFalse(s.add_new(5))

    def test_memoria_limitada(self):
        s = BoundedSet(100)
        for k in range(10_000):
            s.add_new(k)
        self.assertEqual(len(s), 100)
        self.assertEqual(len(s.order), 100)

    def test_recorda_os_recentes_esquece_os_antigos(self):
        s = BoundedSet(100)
        for k in range(1000):
            s.add_new(k)
        self.assertFalse(s.add_new(999))
        self.assertTrue(s.add_new(0))

    def test_volta_do_contador_32_bits(self):
        # Sequências a atravessar 2**32 -> 0: não há falsos duplicados.
        s = BoundedSet(100)
        for k in range(2**32 - 150, 2**32 + 150):
            self.assertTrue(s.add_new(k & 0xFFFFFFFF))


if __name__ == "__main__":
    unittest.main()