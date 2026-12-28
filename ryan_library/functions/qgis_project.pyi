import ntpath as ntpath
import os as os
import shutil as shutil
from collections import Counter as Counter
from collections.abc import Sequence as Sequence
from contextlib import suppress as suppress
from dataclasses import dataclass as dataclass
from pathlib import Path as Path
from stat import S_ISREG as S_ISREG
from typing import Literal as Literal
from typing import TypeAlias as TypeAlias
from urllib.parse import SplitResult as SplitResult
from urllib.parse import unquote as unquote
from urllib.parse import urlsplit as urlsplit
from xml.etree import ElementTree as _ElementTree  # noqa: ICN001 - private binding for explicit re-export
from zipfile import ZipFile as ZipFile

from ryan_spatial.functions.qgis_project import QgisAuditMode as QgisAuditMode
from ryan_spatial.functions.qgis_project import QgisDriveMappings as QgisDriveMappings
from ryan_spatial.functions.qgis_project import QgisLayerSource as QgisLayerSource
from ryan_spatial.functions.qgis_project import QgisSourceChange as QgisSourceChange
from ryan_spatial.functions.qgis_project import check_project_attachments as check_project_attachments
from ryan_spatial.functions.qgis_project import ensure_qgd_without_journals as ensure_qgd_without_journals
from ryan_spatial.functions.qgis_project import find_qgis_projects as find_qgis_projects
from ryan_spatial.functions.qgis_project import local_source_path as local_source_path
from ryan_spatial.functions.qgis_project import plan_source_path_changes as plan_source_path_changes
from ryan_spatial.functions.qgis_project import probe_local_file as probe_local_file
from ryan_spatial.functions.qgis_project import project_layer_sources as project_layer_sources
from ryan_spatial.functions.qgis_project import read_project_xml as read_project_xml
from ryan_spatial.functions.qgis_project import validate_drive_mappings as validate_drive_mappings
from ryan_spatial.functions.qgis_project import write_project_path_changes as write_project_path_changes

ET = _ElementTree
