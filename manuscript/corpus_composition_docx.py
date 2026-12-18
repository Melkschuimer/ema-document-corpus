from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile

from docx import Document
from docx.enum.section import WD_ORIENT
from docx.enum.table import WD_CELL_VERTICAL_ALIGNMENT, WD_TABLE_ALIGNMENT
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.oxml import OxmlElement
from docx.oxml.ns import qn
from docx.shared import Inches, Pt

CAPTION = "Table 2. Documents, clean-text word tokens, and median document length by document type."
HEADERS = [
    "Document type",
    "Clean-text word tokens",
    "Number of documents",
    "Median clean words per document",
    "Token share",
    "Document share",
]

COLUMN_WIDTHS = [1.92, 1.03, 0.86, 1.02, 0.67, 0.76]
TABLE_NOTE = (
    "Abbreviations: CHMP, Committee for Medicinal Products for Human Use; DHPC, "
    "direct healthcare professional communication; EU, European Union; MRL, maximum "
    "residue limit; PIP, paediatric investigation plan; PRAC, Pharmacovigilance Risk "
    "Assessment Committee; PSUR, periodic safety update report; PSUSA, PSUR single "
    "assessment; QA, questions and answers; RMP, risk management plan; SmOP, summary "
    "of opinion; SOP, standard operating procedure; WIN, work instruction. Outside-EU "
    "types concern EMA opinions on medicines intended for use outside the EU "
    "(EU-M4all, formerly Article 58)."
)


def _parse_markdown_table(markdown):
    lines = [line.strip() for line in markdown.splitlines() if line.strip()]
    if len(lines) < 3:
        raise ValueError("Expected a Markdown table with a header and at least one row")

    def cells(line):
        return [cell.strip() for cell in line.strip("|").split("|")]

    header = cells(lines[0])
    if header != HEADERS:
        raise ValueError(f"Expected headers {HEADERS!r}, got {header!r}")

    separator = cells(lines[1])
    if len(separator) != len(HEADERS) or any(
        len(cell.strip(":").strip("-")) or cell.count("-") < 3
        for cell in separator
    ):
        raise ValueError("Invalid Markdown table separator")

    rows = [cells(line) for line in lines[2:]]
    if any(len(row) != len(HEADERS) for row in rows):
        raise ValueError(f"Every table row must contain {len(HEADERS)} cells")
    if rows[-1][0] != "Total":
        raise ValueError("The final row must be Total")
    return rows


def _set_font(run, name, size):
    run.font.name = name
    run.font.size = Pt(size)
    properties = run._element.get_or_add_rPr()
    fonts = properties.rFonts
    if fonts is None:
        fonts = OxmlElement("w:rFonts")
        properties.insert(0, fonts)
    for attribute in ("ascii", "hAnsi", "cs", "eastAsia"):
        fonts.set(qn("w:" + attribute), name)


def _set_text(cell, text, *, font, size, alignment, before=0, after=0):
    paragraph = cell.paragraphs[0]
    for child in list(paragraph._element):
        if child.tag != qn("w:pPr"):
            paragraph._element.remove(child)
    paragraph.alignment = alignment
    paragraph.paragraph_format.space_before = Pt(before)
    paragraph.paragraph_format.space_after = Pt(after)
    paragraph.paragraph_format.line_spacing = 1.0
    _set_font(paragraph.add_run(text), font, size)


def _set_margins(cell, top=28, start=80, bottom=28, end=80):
    properties = cell._tc.get_or_add_tcPr()
    margins = properties.first_child_found_in("w:tcMar")
    if margins is None:
        margins = OxmlElement("w:tcMar")
        properties.append(margins)
    for edge, value in (("top", top), ("start", start), ("bottom", bottom), ("end", end)):
        node = margins.find(qn("w:" + edge))
        if node is None:
            node = OxmlElement("w:" + edge)
            margins.append(node)
        node.set(qn("w:w"), str(value))
        node.set(qn("w:type"), "dxa")


def _set_borders(cell, **edges):
    properties = cell._tc.get_or_add_tcPr()
    borders = properties.first_child_found_in("w:tcBorders")
    if borders is None:
        borders = OxmlElement("w:tcBorders")
        properties.append(borders)
    for edge, attributes in edges.items():
        node = borders.find(qn("w:" + edge))
        if node is None:
            node = OxmlElement("w:" + edge)
            borders.append(node)
        for key, value in attributes.items():
            node.set(qn("w:" + key), str(value))


def _prevent_split(row):
    row._tr.get_or_add_trPr().append(OxmlElement("w:cantSplit"))


def _repeat_header(row):
    node = OxmlElement("w:tblHeader")
    node.set(qn("w:val"), "true")
    row._tr.get_or_add_trPr().append(node)


def _add_font_metadata(output_path):
    declarations = b"".join(
        [
            b'<w:font w:name="TisaPro"><w:altName w:val="Calibri"/><w:family w:val="roman"/><w:pitch w:val="variable"/></w:font>',
            b'<w:font w:name="TisaPro-Light"><w:altName w:val="Calibri"/><w:family w:val="roman"/><w:pitch w:val="variable"/></w:font>',
            b'<w:font w:name="Tisa Sans Pro Med"><w:altName w:val="Calibri"/><w:family w:val="swiss"/><w:pitch w:val="variable"/></w:font>',
            b'<w:font w:name="Tisa Pro Bold"><w:altName w:val="Calibri"/><w:family w:val="roman"/><w:pitch w:val="variable"/></w:font>',
        ]
    )
    temporary = output_path.with_suffix(".tmp.docx")
    with ZipFile(output_path) as source, ZipFile(temporary, "w", ZIP_DEFLATED) as target:
        for item in source.infolist():
            content = source.read(item.filename)
            if item.filename == "word/fontTable.xml":
                content = content.replace(b"</w:fonts>", declarations + b"</w:fonts>")
            target.writestr(item, content)
    temporary.replace(output_path)


def write_corpus_composition_docx(markdown, output_path):
    """Write the notebook's corpus-composition Markdown table as a styled DOCX."""
    rows = _parse_markdown_table(markdown)
    output_path = Path(output_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)

    document = Document()
    section = document.sections[0]
    section.orientation = WD_ORIENT.PORTRAIT
    section.page_width = Inches(8.268)
    section.page_height = Inches(11.694)
    section.top_margin = Inches(1)
    section.bottom_margin = Inches(1)
    section.left_margin = Inches(1)
    section.right_margin = Inches(1)

    normal = document.styles["Normal"]
    normal.font.name = "TisaPro-Light"
    normal.font.size = Pt(9)
    normal.paragraph_format.space_after = Pt(0)
    normal.paragraph_format.line_spacing = 1.0

    table = document.add_table(rows=len(rows) + 2, cols=len(HEADERS))
    table.alignment = WD_TABLE_ALIGNMENT.CENTER
    table.autofit = False
    layout = OxmlElement("w:tblLayout")
    layout.set(qn("w:type"), "fixed")
    table._tbl.tblPr.append(layout)

    widths = [Inches(value) for value in COLUMN_WIDTHS]
    for index, width in enumerate(widths):
        table.columns[index].width = width
    for row in table.rows:
        _prevent_split(row)
        for index, cell in enumerate(row.cells):
            cell.width = widths[index]
            cell.vertical_alignment = WD_CELL_VERTICAL_ALIGNMENT.CENTER
            _set_margins(cell)
            _set_borders(
                cell,
                top={"val": "nil"},
                left={"val": "nil"},
                bottom={"val": "nil"},
                right={"val": "nil"},
            )

    caption = table.rows[0].cells[0]
    for cell in table.rows[0].cells[1:]:
        caption = caption.merge(cell)
    _set_text(
        table.rows[0].cells[0],
        CAPTION,
        font="TisaPro",
        size=9,
        alignment=WD_ALIGN_PARAGRAPH.CENTER,
        after=7,
    )
    _set_margins(table.rows[0].cells[0], top=0, start=0, bottom=70, end=0)

    header_row = table.rows[1]
    _repeat_header(header_row)
    for index, header in enumerate(HEADERS):
        alignment = WD_ALIGN_PARAGRAPH.LEFT if index == 0 else WD_ALIGN_PARAGRAPH.RIGHT
        _set_text(
            header_row.cells[index],
            header,
            font="Tisa Sans Pro Med",
            size=10,
            alignment=alignment,
            after=3,
        )
        _set_borders(
            header_row.cells[index],
            top={"val": "nil"},
            left={"val": "nil"},
            bottom={"val": "single", "sz": "12", "space": "0", "color": "000000"},
            right=(
                {"val": "dotted", "sz": "2", "space": "0", "color": "777777"}
                if index == 0
                else {"val": "nil"}
            ),
        )
        _set_margins(header_row.cells[index], top=25, start=80, bottom=75, end=80)

    for row_index, values in enumerate(rows[:-1], start=2):
        for column_index, value in enumerate(values):
            alignment = (
                WD_ALIGN_PARAGRAPH.LEFT
                if column_index == 0
                else WD_ALIGN_PARAGRAPH.RIGHT
            )
            _set_text(
                table.rows[row_index].cells[column_index],
                value,
                font="TisaPro-Light",
                size=9,
                alignment=alignment,
                before=1 if row_index == 2 else 0,
                after=1,
            )
        _set_borders(
            table.rows[row_index].cells[0],
            top={"val": "nil"},
            left={"val": "nil"},
            bottom={"val": "nil"},
            right={"val": "dotted", "sz": "2", "space": "0", "color": "777777"},
        )

    total_row = table.rows[-1]
    for column_index, value in enumerate(rows[-1]):
        alignment = (
            WD_ALIGN_PARAGRAPH.LEFT
            if column_index == 0
            else WD_ALIGN_PARAGRAPH.RIGHT
        )
        _set_text(
            total_row.cells[column_index],
            value,
            font="Tisa Pro Bold",
            size=9,
            alignment=alignment,
            before=2,
        )
        _set_borders(
            total_row.cells[column_index],
            top={"val": "single", "sz": "6", "space": "0", "color": "777777"},
            left={"val": "nil"},
            bottom={"val": "nil"},
            right=(
                {"val": "dotted", "sz": "2", "space": "0", "color": "777777"}
                if column_index == 0
                else {"val": "nil"}
            ),
        )
        _set_margins(total_row.cells[column_index], top=65, start=80, bottom=38, end=80)

    note = document.add_paragraph()
    note.paragraph_format.space_before = Pt(6)
    _set_font(note.add_run(TABLE_NOTE), "TisaPro-Light", 9)

    document.core_properties.title = CAPTION.removeprefix("Table 2. ")
    document.save(output_path)
    _add_font_metadata(output_path)
