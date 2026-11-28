import argparse
from pathlib import Path

import pandas as pd

from otsokop.odoo import Odoo

FIELDS = [
    "id",
    "name",
    "sale_ok",
    "purchase_ok",
    "categ_id",
    "list_price",
    "fiscal_classification_id",
    "standard_price",
    "to_weight",
    "seller_ids",
    "weight",
    "price_weight",
    "volume",
    "price_volume",
    "country_id",
    "department_id",
    "origin_description",
    "label_ids",
]
HEADERS = [
    "Identifiant",
    "Libellé de l’article",
    "Peut être vendu",
    "Peut être acheté",
    "Catégorie d’article",
    "Prix de vente",
    "Catégorie fiscale",
    "Coût",
    "À peser avec une balance",
    "Nom du Fournisseur",
    "Poids brut",
    "Prix/kg",
    "Volume",
    "Prix/L",
    "Pays d’origine",
    "Département d’origine",
    "Complément d’origine",
    "Liste des labels",
]
MANY2ONE_FIELDS = (
    "categ_id",
    "fiscal_classification_id",
    "country_id",
    "department_id",
)
MULTIPLE_RELATIONS = {
    "seller_ids": "product.supplierinfo",
    "label_ids": "product.label",
}
CONTEXT = {"active_test": False, "lang": "fr_FR"}
BATCH_SIZE = 1000
CURRENCY_FIELDS = ("list_price", "standard_price", "price_weight", "price_volume")


def export_products(client, output_path):
    products = []
    offset = 0
    while True:
        batch = client.execute_kw(
            "product.template",
            "search_read",
            [[], FIELDS],
            {
                "context": CONTEXT,
                "offset": offset,
                "limit": BATCH_SIZE,
                "order": "id",
            },
        )
        if batch is None:
            raise RuntimeError("Could not read product templates from Odoo")
        if not batch:
            break
        products.extend(batch)
        offset += len(batch)

    related_names = {}
    for field, model in MULTIPLE_RELATIONS.items():
        ids = sorted(
            {record_id for product in products for record_id in product[field]}
        )
        names = {}
        for start in range(0, len(ids), BATCH_SIZE):
            batch_ids = ids[start : start + BATCH_SIZE]
            result = client.execute_kw(
                model, "name_get", [batch_ids], {"context": CONTEXT}
            )
            if result is None:
                raise RuntimeError(f"Could not read display names from {model}")
            names.update(result)
        missing = set(ids) - names.keys()
        if missing:
            raise RuntimeError(
                f"Missing display names in {model} for IDs: {sorted(missing)}"
            )
        related_names[field] = names

    output_path = Path(output_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    rows = []
    for product in products:
        row = {field: product[field] for field in FIELDS}
        if row["origin_description"] is False:
            row["origin_description"] = ""
        for field in MANY2ONE_FIELDS:
            row[field] = product[field][1] if product[field] else ""
        for field in MULTIPLE_RELATIONS:
            row[field] = ";".join(
                related_names[field][record_id] for record_id in product[field]
            )
        rows.append(row)
    with pd.ExcelWriter(output_path, engine="openpyxl") as writer:
        pd.DataFrame(rows, columns=FIELDS).to_excel(writer, index=False, header=HEADERS)
        worksheet = writer.sheets["Sheet1"]
        for field in CURRENCY_FIELDS:
            column = FIELDS.index(field) + 1
            for row_number in range(2, len(rows) + 2):
                worksheet.cell(row_number, column).number_format = "#,##0.00 [$€-40C]"
    return len(products)


def main():
    parser = argparse.ArgumentParser(
        description="Export Odoo product templates to XLSX"
    )
    parser.add_argument(
        "output",
        nargs="?",
        default="output/products_export.xlsx",
        help="XLSX output path",
    )
    args = parser.parse_args()
    count = export_products(Odoo(), args.output)
    print(f"Exported {count} products to {args.output}")


if __name__ == "__main__":
    main()
