from pypdf import PdfReader

pdf_path = r"C:\Users\morschal\PycharmProjects\paddle_controller\apt_communications_protocol.pdf"
reader = PdfReader(pdf_path)
print(f"pages={len(reader.pages)}")

for p in [44, 81, 83, 129, 431, 432]:
    t = reader.pages[p - 1].extract_text() or ""
    print("\n" + "=" * 20 + f" PAGE {p} " + "=" * 20)
    print(t[:12000])
