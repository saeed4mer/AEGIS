import unittest

from lab.ui3_dataset import FIELDS, MAX_BYTES, assess, sample_csv


def csv(*rows):
    return ",".join(FIELDS) + "\n" + "\n".join(rows) + "\n"


class IntakeDatasetTests(unittest.TestCase):
    def test_sample_is_reproducible_and_preserves_ordered_lines(self):
        text = sample_csv(8, 42)
        self.assertEqual(text, sample_csv(8, 42))
        report = assess(text)
        self.assertTrue(report.report()["ready"])
        self.assertEqual(len(report.invoices), 8)
        self.assertEqual([invoice.id for invoice in report.invoices], list(range(101, 109)))
        self.assertEqual(sum(len(invoice.lines) for invoice in report.invoices), report.stats["rows"])

    def test_mapping_utf8_bom_and_physical_line_positions(self):
        source = '\ufeff"id, ref",ordinal,net,vat,total,ccy,notes\r\n5,2,120,10,210,AED,"a\r\nb"\r\n5,1,80,10,210,AED,ok\r\n'
        mapping = dict(zip(FIELDS, range(6)))
        report = assess(source, mapping)
        self.assertEqual(report.headers[0], "id, ref")
        self.assertEqual([row["row"] for row in report.preview], [2, 4])
        self.assertEqual(report.invoices[0].lines, (80, 120))
        self.assertFalse(assess(source).report()["ready"])
        mapping["currency"] = mapping["invoice_id"]
        self.assertFalse(assess(source, mapping).report()["ready"])

    def test_reports_duplicate_missing_invalid_and_financial_findings(self):
        report = assess(csv(
            "01,1,200,10,210,AED", "1,1,200,10,210,AED",
            "2,1,,10,210,AED", "3,1,-200,10,210,USD",
            "4,1,199,10,209,AED", "5,2,200,10,210,AED",
        ))
        self.assertFalse(report.report()["ready"])
        self.assertEqual(report.stats["duplicates"], 1)
        self.assertEqual(report.stats["missing"], 1)
        self.assertEqual(report.stats["invalid"], 3)
        self.assertEqual(report.stats["financial"], 1)
        self.assertEqual({issue["row"] for issue in report.issues}, {3, 4, 5, 6, 7})

    def test_repeated_totals_must_agree_and_bigint_amounts_remain_exact(self):
        self.assertFalse(assess(csv("7,1,100,10,210,AED", "7,2,100,11,211,AED")).invoices)
        tax = 439_208_192_231_179_800
        net = tax * 20
        gross = net + tax
        self.assertEqual(assess(csv(f"7,1,{net},{tax},{gross},AED")).invoices[0].gross, gross)
        self.assertFalse(assess(csv(f"7,1,{net},{tax},{gross + 1},AED")).invoices)

    def test_oversize_bad_csv_and_ambiguous_mapping_are_refused(self):
        for text in ("x" * (MAX_BYTES + 1), csv('1,1,"2,0,0,AED'), "invoice_id,Invoice_id\n1,2\n"):
            with self.subTest(prefix=text[:25]):
                self.assertFalse(assess(text).report()["ready"])
        header = ",".join(FIELDS).replace("line_number", "line-number,line number")
        self.assertIsNone(assess(header + "\n7,1,1,200,10,210,AED\n").mapping["line_number"])


if __name__ == "__main__":
    unittest.main()
