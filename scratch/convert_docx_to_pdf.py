import os
import sys

def convert_docx_to_pdf(docx_path, pdf_path):
    # Absolute paths are required for COM interface
    docx_path = os.path.abspath(docx_path)
    pdf_path = os.path.abspath(pdf_path)
    
    print(f"Attempting to convert:\n  Input:  {docx_path}\n  Output: {pdf_path}")
    
    try:
        import win32com.client
    except ImportError:
        print("Error: pywin32 is not installed or import failed.", file=sys.stderr)
        return False
        
    try:
        # Initialize word application
        word = win32com.client.Dispatch("Word.Application")
        word.Visible = False
    except Exception as e:
        print(f"Error: Could not start Microsoft Word. Ensure MS Word is installed. Details: {e}", file=sys.stderr)
        return False
        
    doc = None
    try:
        # Open document
        doc = word.Documents.Open(docx_path)
        # Save as PDF (Format code for PDF is 17)
        doc.SaveAs(pdf_path, FileFormat=17)
        print("Successfully converted DOCX to PDF using MS Word COM interface.")
        return True
    except Exception as e:
        print(f"Error during conversion: {e}", file=sys.stderr)
        return False
    finally:
        if doc is not None:
            doc.Close()
        word.Quit()

if __name__ == "__main__":
    docx_file = "docs/submission_summary.docx"
    pdf_file = "docs/submission_summary.pdf"
    convert_docx_to_pdf(docx_file, pdf_file)
