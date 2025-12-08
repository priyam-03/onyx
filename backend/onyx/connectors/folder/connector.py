import hashlib
import os
from typing import Any

from onyx.configs.app_configs import INDEX_BATCH_SIZE
from onyx.configs.constants import DocumentSource
from onyx.configs.constants import FileOrigin
from onyx.connectors.file.connector import _process_file
from onyx.connectors.interfaces import GenerateDocumentsOutput
from onyx.connectors.interfaces import LoadConnector
from onyx.connectors.models import Document
from onyx.file_processing.extract_file_text import extract_file_text
from onyx.file_processing.extract_file_text import get_file_ext
from onyx.file_processing.extract_file_text import is_accepted_file_ext
from onyx.file_processing.extract_file_text import OnyxExtensionType
from onyx.file_store.file_store import get_default_file_store
from onyx.file_store.models import ChatFileType
from onyx.server.query_and_chat.chat_utils import mime_type_to_chat_file_type
from onyx.utils.file_types import PDF_MIME_TYPE
from onyx.utils.logger import setup_logger

logger = setup_logger()


def _should_process_file(file_path: str) -> bool:
    """
    Skip directories and hidden files (starting with .).
    Similar to the logic in upload_files for file connector.
    """
    normalized_path = os.path.normpath(file_path)
    # Skip hidden files and directories
    return not any(part.startswith(".") for part in normalized_path.split(os.sep))


def _scan_folder_recursively(folder_path: str) -> list[tuple[str, str]]:
    """
    Recursively scan a folder and return list of (file_path, file_name) tuples.
    
    Args:
        folder_path: Path to the folder to scan
        
    Returns:
        List of tuples (full_path, relative_path) for all files in the folder
    """
    files = []
    
    if not os.path.exists(folder_path):
        logger.error(f"Folder path does not exist: {folder_path}")
        return files
    
    if not os.path.isdir(folder_path):
        logger.error(f"Path is not a directory: {folder_path}")
        return files
    
    try:
        # Recursively walk through all files in the folder
        for root, dirs, filenames in os.walk(folder_path):
            # Skip hidden directories
            dirs[:] = [d for d in dirs if not d.startswith(".")]
            
            for filename in filenames:
                # Skip hidden files
                if filename.startswith("."):
                    continue
                
                full_path = os.path.join(root, filename)
                relative_path = os.path.relpath(full_path, folder_path)
                
                # Check if we should process this file
                if not _should_process_file(relative_path):
                    continue
                
                # Check if file has accepted extension
                extension = get_file_ext(filename)
                if not is_accepted_file_ext(extension, OnyxExtensionType.All):
                    logger.debug(
                        f"Skipping file '{full_path}' with unrecognized extension '{extension}'"
                    )
                    continue
                
                files.append((full_path, relative_path))
        
        logger.info(f"Scanned folder '{folder_path}' and found {len(files)} files")
        return files
    
    except Exception as e:
        logger.error(f"Error scanning folder '{folder_path}': {e}")
        raise


def _generate_file_id_from_path(full_path: str) -> str:
    """
    Generate a consistent file_id from file path and metadata.
    Uses file path, size, and mtime to create a unique but consistent ID.
    """
    try:
        stat = os.stat(full_path)
        # Use path, size, and mtime to create a unique identifier
        file_info = f"{full_path}:{stat.st_size}:{stat.st_mtime}"
        file_hash = hashlib.sha256(file_info.encode()).hexdigest()[:16]
        return f"folder_{file_hash}"
    except Exception as e:
        logger.warning(f"Failed to generate file_id for {full_path}: {e}")
        # Fallback to just hashing the path
        return f"folder_{hashlib.sha256(full_path.encode()).hexdigest()[:16]}"


def _prepare_files_from_folder(
    folder_path: str, file_store, store_originals: bool = False
) -> tuple[list[tuple[str, str, str, dict[str, Any]]], dict[str, Any]]:
    """
    Scan folder and prepare files for processing.
    
    For space efficiency:
    - Non-PDF documents: Extract text and store only text (much smaller)
    - PDFs: Process directly without storing (images extracted separately)
    - Images: Store the image (needed for display, but smaller than docs)
    
    Args:
        folder_path: Path to folder to scan
        file_store: File store instance
        store_originals: If True, store original files (legacy behavior)
    
    Returns:
        Tuple of (list of (file_id, file_path, file_name, metadata), metadata_dict)
    """
    file_info_list = []
    metadata = {}
    
    files_to_process = _scan_folder_recursively(folder_path)
    
    for full_path, relative_path in files_to_process:
        try:
            import mimetypes
            
            mime_type, _ = mimetypes.guess_type(full_path)
            if mime_type is None:
                mime_type = "application/octet-stream"
            
            file_name = os.path.basename(relative_path)
            file_id = _generate_file_id_from_path(full_path)
            
            # Store metadata
            file_metadata = {
                "relative_path": relative_path,
                "full_path": full_path,
            }
            metadata[file_name] = file_metadata
            
            if store_originals:
                # Legacy behavior: store original files
                with open(full_path, "rb") as file_handle:
                    file_store.save_file(
                        content=file_handle,
                        file_id=file_id,
                        display_name=file_name,
                        file_origin=FileOrigin.CONNECTOR,
                        file_type=mime_type,
                    )
                logger.debug(f"Stored original file '{relative_path}' with ID '{file_id}'")
            else:
                # Space-efficient: only store extracted content
                chat_file_type = mime_type_to_chat_file_type(mime_type)
                
                # For non-PDF documents, extract and store only text
                # Note: We store as text/plain but keep original filename so extract_text_and_images
                # can handle it correctly (it uses file extension, not content_type)
                if chat_file_type == ChatFileType.DOC and mime_type != PDF_MIME_TYPE:
                    try:
                        with open(full_path, "rb") as file_handle:
                            extracted_text = extract_file_text(file_handle, file_name)
                        
                        import io
                        # Store extracted text but keep original filename with extension
                        # This allows extract_text_and_images to process it correctly
                        # when we read it back (it checks extension, not content_type)
                        text_file_id = file_store.save_file(
                            content=io.BytesIO(extracted_text.encode()),
                            file_id=file_id,
                            display_name=file_name,  # Keep original filename with extension
                            file_origin=FileOrigin.CONNECTOR,
                            file_type="text/plain",  # Content is plain text
                            file_metadata={"original_mime_type": mime_type},  # Store original type
                        )
                        logger.debug(
                            f"Stored extracted text for '{relative_path}' (ID: {text_file_id}) "
                            f"instead of original file"
                        )
                    except Exception as e:
                        logger.warning(
                            f"Failed to extract text from '{full_path}': {e}. "
                            f"Will process directly without storing."
                        )
                        # Continue without storing - we'll process directly
                
                # For PDFs and images, we process directly without storing originals
                # (PDFs: images extracted separately, Images: stored during processing)
                elif mime_type == PDF_MIME_TYPE:
                    logger.debug(
                        f"Will process PDF '{relative_path}' directly without storing original"
                    )
                # Images will be stored during _process_file if needed
            
            file_info_list.append((file_id, full_path, file_name, file_metadata))
        
        except Exception as e:
            logger.error(f"Failed to prepare file '{full_path}': {e}")
            continue
    
    return file_info_list, metadata


class FolderConnector(LoadConnector):
    """
    Connector that reads files from a local folder path and yields Documents.
    Similar to LocalFileConnector but accepts a folder path instead of file IDs.
    
    The folder is scanned recursively on each indexing run. For space efficiency,
    files are processed directly from disk without storing originals in MinIO:
    - Non-PDF documents: Only extracted text is stored (much smaller)
    - PDFs: Processed directly, images extracted separately
    - Images: Stored during processing (needed for display)
    
    This saves significant storage space compared to storing original files.
    """

    def __init__(
        self,
        folder_path: str,
        batch_size: int = INDEX_BATCH_SIZE,
    ) -> None:
        self.folder_path = folder_path
        self.batch_size = batch_size
        self.pdf_pass: str | None = None

    def _prepare_folder_files(
        self, store_originals: bool = False
    ) -> tuple[list[tuple[str, str, str, dict[str, Any]]], dict[str, Any]]:
        """
        Scan folder and prepare files for processing.
        
        Args:
            store_originals: If True, store original files in MinIO (uses more space)
                           If False, process files directly from disk (space-efficient)
        """
        file_store = get_default_file_store()
        return _prepare_files_from_folder(self.folder_path, file_store, store_originals)

    def load_credentials(self, credentials: dict[str, Any]) -> dict[str, Any] | None:
        self.pdf_pass = credentials.get("pdf_password")
        return None

    def load_from_state(self) -> GenerateDocumentsOutput:
        """
        Scans the folder, processes files directly from disk (space-efficient),
        tries to parse text or images, and yields Document batches.
        
        Files are processed directly from disk without storing originals in MinIO
        to save storage space. Only extracted text (for non-PDF docs) and images
        are stored when necessary.
        """
        # Scan folder and prepare files (without storing originals)
        logger.info(f"Starting folder connector scan for path: '{self.folder_path}'")
        file_info_list, metadata = self._prepare_folder_files(store_originals=False)
        
        if not file_info_list:
            logger.warning(
                f"No files found in folder '{self.folder_path}'. "
                f"Check if path exists and is accessible from container."
            )
            return
        
        logger.info(f"Found {len(file_info_list)} files to process from folder '{self.folder_path}'")
        
        documents: list[Document] = []
        file_store = get_default_file_store()

        for file_id, full_path, file_name, file_meta in file_info_list:
            try:
                # Check if file was stored (e.g., extracted text for non-PDF docs)
                # read_file_record raises RuntimeError if file doesn't exist, so we catch it
                try:
                    file_record = file_store.read_file_record(file_id=file_id)
                    # File was stored (extracted text for non-PDF docs)
                    file_io = file_store.read_file(file_id=file_id, mode="b")
                    # Ensure file handle is at the beginning
                    if hasattr(file_io, "seek"):
                        file_io.seek(0)
                    # Use stored file_type (which is "text/plain" for extracted text)
                    # Note: extract_text_and_images will use the extension to determine processing,
                    # but for stored extracted text, the content is already plain text, so
                    # it should be handled correctly by the text extraction path
                    file_type = file_record.file_type
                    display_name = file_record.display_name
                except RuntimeError:
                    # File not stored (PDF or image), process directly from disk
                    file_record = None
                    file_io = open(full_path, "rb")
                    # Ensure file handle is at the beginning
                    if hasattr(file_io, "seek"):
                        file_io.seek(0)
                    import mimetypes
                    mime_type, _ = mimetypes.guess_type(full_path)
                    file_type = mime_type or "application/octet-stream"
                    display_name = file_name
                
                file_metadata = file_meta.copy()
                if "connector_type" not in file_metadata:
                    file_metadata["connector_type"] = DocumentSource.FOLDER.value
                
                new_docs = _process_file(
                    file_id=file_id,
                    file_name=display_name,
                    file=file_io,
                    metadata=file_metadata,
                    pdf_pass=self.pdf_pass,
                    file_type=file_type,
                )
                documents.extend(new_docs)
                
                # Close file if we opened it directly
                if not file_record and hasattr(file_io, "close"):
                    file_io.close()

                if len(documents) >= self.batch_size:
                    yield documents
                    documents = []
            
            except Exception as e:
                logger.error(
                    f"Failed to process file '{full_path}': {e}",
                    exc_info=True  # Include full traceback for debugging
                )
                continue

        if documents:
            yield documents

