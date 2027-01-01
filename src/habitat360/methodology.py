"""dim_dpe_methodology : périodes [valid_from, valid_to[. Toute modification passe par une PR."""
from datetime import date

SCHEMA = ("methodology_id string, valid_from date, valid_to date, reference_surface_rule string, "
          "electricity_conversion_factor double")
STANDARD, PETITES = "seuils standards", "seuils adaptes si surface de reference <= 40 m2"
ROWS = [
    ("DPE_2021_07", date(2021, 7, 1), date(2024, 7, 1), STANDARD, 2.3),
    ("DPE_2024_07", date(2024, 7, 1), date(2026, 1, 1), PETITES, 2.3),
    ("DPE_2026_01", date(2026, 1, 1), date(2027, 1, 1), PETITES, 1.9),
    ("DPE_2027_01", date(2027, 1, 1), None, PETITES, 1.7),
]
