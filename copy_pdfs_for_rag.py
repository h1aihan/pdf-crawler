#!/usr/bin/env python3
"""
Copy PDF files from output/pdfs/ to supermicro-rag/ directory for RAG implementation.
"""

import os
import shutil
from pathlib import Path


def copy_pdfs_for_rag(source_dir: str = "./output/pdfs", dest_dir: str = "../supermicro-rag/pdfs"):
    """
    Copy all PDF files from source directory to destination directory.
    
    Args:
        source_dir: Source directory containing PDFs (default: ./output/pdfs)
        dest_dir: Destination directory for RAG project (default: ./supermicro-rag/pdfs)
    """
    source_path = Path(source_dir)
    dest_path = Path(dest_dir)
    
    # Check if source directory exists
    if not source_path.exists():
        print(f"Error: Source directory '{source_dir}' does not exist.")
        print("Please run the scraper first to download PDFs.")
        return
    
    # Create destination directory
    dest_path.mkdir(parents=True, exist_ok=True)
    
    # Find all PDF files
    pdf_files = list(source_path.glob("*.pdf"))
    
    if not pdf_files:
        print(f"No PDF files found in '{source_dir}'")
        return
    
    print(f"Found {len(pdf_files)} PDF files in '{source_dir}'")
    print(f"Copying to '{dest_dir}'...")
    
    copied = 0
    skipped = 0
    errors = 0
    
    for pdf_file in pdf_files:
        dest_file = dest_path / pdf_file.name
        
        # Skip if file already exists (resume capability)
        if dest_file.exists():
            skipped += 1
            continue
        
        try:
            shutil.copy2(pdf_file, dest_file)
            copied += 1
            if copied % 100 == 0:
                print(f"  Copied {copied} files...")
        except Exception as e:
            errors += 1
            print(f"  Error copying {pdf_file.name}: {e}")
    
    print(f"\nCopy complete!")
    print(f"  Copied: {copied} files")
    print(f"  Skipped (already exist): {skipped} files")
    print(f"  Errors: {errors} files")
    print(f"\nPDFs are now available in: {dest_path.absolute()}")


if __name__ == "__main__":
    import argparse
    
    parser = argparse.ArgumentParser(
        description="Copy PDF files from scraper output to RAG project directory"
    )
    parser.add_argument(
        "--source",
        default="./output/pdfs",
        help="Source directory containing PDFs (default: ./output/pdfs)"
    )
    parser.add_argument(
        "--dest",
        default="../supermicro-rag/pdfs",
        help="Destination directory for RAG project (default: ../supermicro-rag/pdfs)"
    )
    
    args = parser.parse_args()
    copy_pdfs_for_rag(args.source, args.dest)
