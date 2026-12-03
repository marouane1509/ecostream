"""Tests de streaming/dedup.py. Lancer depuis le dossier ecostream :
    python -m unittest discover -s tests -v
"""

import unittest

from streaming.dedup import MemoireDoublons

ID_1 = "3f2b9c1e-8a4d-4e7b-9c61-2d5f0a7b8e14"
ID_2 = "7c1d2e3f-4a5b-4c6d-8e7f-9a0b1c2d3e4f"
ID_3 = "0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d"


class TestMemoireDoublons(unittest.TestCase):

    def test_premier_passage_pas_doublon(self):
        memoire = MemoireDoublons()
        self.assertFalse(memoire.est_doublon(ID_1))

    def test_deuxieme_passage_doublon(self):
        memoire = MemoireDoublons()
        memoire.est_doublon(ID_1)
        self.assertTrue(memoire.est_doublon(ID_1))
        self.assertTrue(memoire.est_doublon(ID_1))
        self.assertEqual(len(memoire), 1)

    def test_majuscules_meme_mesure(self):
        memoire = MemoireDoublons()
        memoire.est_doublon(ID_1)
        self.assertTrue(memoire.est_doublon(ID_1.upper()))

    def test_identifiants_differents(self):
        memoire = MemoireDoublons()
        self.assertFalse(memoire.est_doublon(ID_1))
        self.assertFalse(memoire.est_doublon(ID_2))

    def test_memoire_limitee_oublie_le_plus_ancien(self):
        memoire = MemoireDoublons(taille_max=2)
        memoire.est_doublon(ID_1)
        memoire.est_doublon(ID_2)
        memoire.est_doublon(ID_3)          # ID_1 est oublié
        self.assertEqual(len(memoire), 2)
        self.assertTrue(memoire.est_doublon(ID_3))
        self.assertTrue(memoire.est_doublon(ID_2))
        self.assertFalse(memoire.est_doublon(ID_1))

    def test_taille_invalide(self):
        with self.assertRaises(ValueError):
            MemoireDoublons(taille_max=0)

    def test_beaucoup_de_messages_memoire_bornee(self):
        memoire = MemoireDoublons(taille_max=1000)
        for numero in range(5000):
            memoire.est_doublon(f"00000000-0000-4000-8000-{numero:012d}")
        self.assertEqual(len(memoire), 1000)
        self.assertEqual(len(memoire.vus), 1000)


if __name__ == "__main__":
    unittest.main()
