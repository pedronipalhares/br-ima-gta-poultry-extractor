import pandas as pd
import requests
import warnings
import logging
import sys
import time
import io
import re
from typing import Dict, List, Optional, Tuple
from datetime import datetime
from pathlib import Path
from bs4 import BeautifulSoup
from import_utils import save_dataset, ensure_datasets_dir
from requests.adapters import HTTPAdapter
from requests.packages.urllib3.util.retry import Retry
import urllib3
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed

# Offline compatibility.
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from offline_io import track_run, record_series  # noqa: E402
OFFLINE_ENABLED = True

# Disable SSL warnings
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Suppress warnings
warnings.filterwarnings("ignore")
warnings.simplefilter(action='ignore', category=FutureWarning)


class BrazilIMAGTAPoultryExtractor:
    """
    Extract GTA (Guia de Trânsito Animal) poultry data from IMA Minas Gerais transparency portal.
    Downloads monthly Excel files from 2023 onwards and consolidates poultry (galinha) data.
    """
    
    def __init__(self):
        self.base_url = "https://www.ima.mg.gov.br/transparencia/14-transparencia"
        self.filename = "BR_IMA_GTA_POULTRY.csv"
        self.session = self._create_session()
        
        # Portuguese month names to numbers
        self.month_names = {
            'janeiro': 1, 'fevereiro': 2, 'março': 3, 'marco': 3,
            'abril': 4, 'maio': 5, 'junho': 6,
            'julho': 7, 'agosto': 8, 'setembro': 9,
            'outubro': 10, 'novembro': 11, 'dezembro': 12
        }
        
        # Type translations (Portuguese to English)
        self.type_translations = {
            'CRIA': 'Rearing',
            'RECRIA': 'Rearing',
            'ENGORDA': 'Fattening',
            'REPRODUÇÃO': 'Reproduction',
            'REPRODUCAO': 'Reproduction',
            'POSTURA': 'Laying',
            'ABATE': 'Slaughter',
            'ABATE SANITÁRIO': 'Slaughter',
            'ABATE SANITARIO': 'Slaughter',
            'INDUSTRIALIZAÇÃO': 'Industrialization',
            'INDUSTRIALIZACAO': 'Industrialization',
            'COMERCIALIZAÇÃO': 'Commercialization',
            'COMERCIALIZACAO': 'Commercialization',
            'EXPORTAÇÃO': 'Export',
            'EXPORTACAO': 'Export',
            'INCUBAÇÃO': 'Incubation',
            'INCUBACAO': 'Incubation',
            'AGLOMERAÇÃO COM FINALIDADE COMERCIAL': 'Commercial Aggregation',
            'AGLOMERACAO COM FINALIDADE COMERCIAL': 'Commercial Aggregation',
            'AGLOMERAÇÃO SEM FINALIDADE COMERCIAL': 'Non-Commercial Aggregation',
            'AGLOMERACAO SEM FINALIDADE COMERCIAL': 'Non-Commercial Aggregation',
            'RETORNO DE FRIGORÍFICO': 'Return from Slaughterhouse',
            'RETORNO DE FRIGORIFICO': 'Return from Slaughterhouse',
            'RETORNO DE AGLOMERAÇÃO': 'Return from Aggregation',
            'RETORNO DE AGLOMERACAO': 'Return from Aggregation',
            'RETORNO À ORIGEM': 'Return to Origin',
            'RETORNO A ORIGEM': 'Return to Origin',
            'ATENDIMENTO VETERINÁRIO': 'Veterinary Care',
            'ATENDIMENTO VETERINARIO': 'Veterinary Care',
            'TRATAMENTO VETERINÁRIO': 'Veterinary Treatment',
            'TRATAMENTO VETERINARIO': 'Veterinary Treatment',
            'QUARENTENA': 'Quarantine',
            'PESAGEM': 'Weighing',
            'PESQUISA': 'Research',
            'USO LABORATORIAL': 'Laboratory Use',
            'TRABALHO': 'Work',
            'OUTROS': 'Other',
            'OUTRO': 'Other',
        }
        
        # Species name
        self.species = "Chicken"
    
    def _create_session(self) -> requests.Session:
        """Create a requests session with retry strategy and proper configuration"""
        session = requests.Session()
        
        # Define retry strategy - reduced retries for faster failure recovery
        retry_strategy = Retry(
            total=3,  # Reduced from 5 to fail faster and retry in parallel
            backoff_factor=1,  # Reduced backoff for speed
            status_forcelist=[429, 500, 502, 503, 504],
            allowed_methods=["HEAD", "GET", "OPTIONS"],
            respect_retry_after_header=True
        )
        
        # Mount adapter with retry strategy and optimized pool size
        adapter = HTTPAdapter(
            max_retries=retry_strategy,
            pool_connections=10,  # Match worker count
            pool_maxsize=10       # Match worker count
        )
        session.mount("http://", adapter)
        session.mount("https://", adapter)
        
        # Set headers
        session.headers.update({
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36',
            'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
            'Accept-Language': 'pt-BR,pt;q=0.9,en-US;q=0.8,en;q=0.7',
            'Accept-Encoding': 'gzip, deflate, br',
            'Connection': 'keep-alive',
            'Referer': 'https://www.ima.mg.gov.br/transparencia/14-transparencia',
        })
        
        return session
    
    def _scrape_download_links(self) -> List[Dict[str, any]]:
        """
        Scrape the IMA transparency page to find Excel file download links.
        Returns list of dicts with url, month, year for files from 2023 onwards.
        """
        logger.info(f"Scraping download links from {self.base_url}")
        
        try:
            response = self.session.get(self.base_url, timeout=30, verify=True)
            response.raise_for_status()
            
            soup = BeautifulSoup(response.content, 'html.parser')
            links = []
            
            seen_urls = set()  # Track URLs to avoid duplicates
            
            # First, find links with data-id attributes (these are for 2023/2024 in popups)
            # These have class='dropfile-file-link' and data-id containing the file ID
            for element in soup.find_all('a', class_=re.compile(r'dropfile', re.I)):
                if 'data-id' in element.attrs:
                    data_id = element.get('data-id', '')
                    text = element.get_text(strip=True).lower()
                    
                    # Extract year and month from text
                    match = re.search(r'(\w+)\s+(\d{4})', text, re.IGNORECASE)
                    if match:
                        month_name = match.group(1).lower()
                        year = int(match.group(2))
                        
                        # Normalize month name. Keep the unaccented form: IMA's
                        # actual filenames use 'marco', not 'março'.
                        month_name = month_name.replace('ç', 'c').replace('ã', 'a').replace('õ', 'o')

                        if year >= 2023 and month_name in self.month_names:
                            # Construct URL using data-id. This is a guess at the
                            # storage path and is frequently wrong (folder id and
                            # dash count both vary), so it is only ever used when
                            # the page exposes no real href for that month.
                            url = f"https://www.ima.mg.gov.br/files/1884/GTA-{year}/{data_id}/GTAs-emitidas---{month_name}-{year}.xlsx"

                            if url not in seen_urls:
                                seen_urls.add(url)
                                links.append({
                                    'url': url,
                                    'month': self.month_names[month_name],
                                    'year': year,
                                    'month_name': month_name,
                                    'synthesized': True
                                })
                                logger.info(f"Found GTA file (from data-id): {month_name} {year} - {url}")
            
            # Find all links that point to Excel files (for 2025 and other visible links)
            # Looking for links with .xlsx extension or containing "GTA" and "emitidas"
            for link in soup.find_all('a', href=True):
                href = link.get('href', '')
                
                # Skip if already seen or if it's a dropfile link (already processed above)
                if href in seen_urls or 'dropfile' in str(link.get('class', [])).lower():
                    continue
                
                text = link.get_text(strip=True).lower()
                
                # Check if it's an Excel file link related to GTAs
                # Also check parent/sibling elements for text
                parent_text = ''
                if link.parent:
                    parent_text = link.parent.get_text(strip=True).lower()
                
                # Get text from nearby elements for better context
                nearby_text = ''
                if link.parent and link.parent.parent:
                    nearby_text = link.parent.parent.get_text(strip=True).lower()
                
                combined_text = f"{text} {parent_text} {nearby_text}"
                
                # Check if it's an Excel file
                is_excel = '.xlsx' in href.lower() or '.xls' in href.lower()
                is_gta_related = 'gta' in combined_text or 'emitida' in combined_text or 'gta' in href.lower()
                
                if is_excel and is_gta_related:
                    # Try multiple patterns to extract month and year
                    month_name = None
                    year = None
                    
                    # Pattern 1: "GTAs emitidas - [month] [year]"
                    match = re.search(r'gta.*?emitida.*?(\w+)\s+(\d{4})', combined_text, re.IGNORECASE)
                    if match:
                        month_name = match.group(1).lower()
                        year = int(match.group(2))
                    
                    # Pattern 2: Just month and year in text
                    if not match:
                        match = re.search(r'(\w+)\s+(\d{4})', combined_text, re.IGNORECASE)
                        if match:
                            potential_month = match.group(1).lower()
                            potential_year = int(match.group(2))
                            # Check if it looks like a month name
                            if potential_month in self.month_names and potential_year >= 2023:
                                month_name = potential_month
                                year = potential_year
                    
                    # Pattern 3: Extract from URL if it contains date info
                    if not match and 'gta' in href.lower():
                        url_match = re.search(r'(\d{4})', href)
                        if url_match:
                            potential_year = int(url_match.group(1))
                            # Try to find month in text
                            for m_name, m_num in self.month_names.items():
                                if m_name in combined_text and potential_year >= 2023:
                                    month_name = m_name
                                    year = potential_year
                                    break
                    
                    if month_name and year:
                        # Normalize month name (remove accents, handle variations)
                        month_name = month_name.replace('ç', 'c').replace('ã', 'a').replace('õ', 'o')
                        # Handle common variations
                        if month_name == 'reproducao':
                            month_name = 'reprodução'

                        if year >= 2023 and month_name in self.month_names:
                            # Construct full URL if relative
                            if href.startswith('http'):
                                url = href
                            elif href.startswith('/'):
                                url = f"https://www.ima.mg.gov.br{href}"
                            else:
                                url = f"{self.base_url}/{href}"
                            
                            # Avoid duplicates
                            if url not in seen_urls:
                                seen_urls.add(url)
                                links.append({
                                    'url': url,
                                    'month': self.month_names[month_name],
                                    'year': year,
                                    'month_name': month_name,
                                    'synthesized': False
                                })
                                logger.info(f"Found GTA file: {month_name} {year} - {url}")
            
            # Also check for links in data attributes or other HTML attributes
            for element in soup.find_all(['div', 'span', 'li', 'td'], class_=True):
                # Look for download links in data attributes
                for attr in ['data-url', 'data-href', 'data-link']:
                    if attr in element.attrs:
                        href = element.attrs[attr]
                        if '.xlsx' in href.lower() or '.xls' in href.lower():
                            text = element.get_text(strip=True).lower()
                            match = re.search(r'(\w+)\s+(\d{4})', text, re.IGNORECASE)
                            if match:
                                month_name = match.group(1).lower().replace('ç', 'c').replace('ã', 'a').replace('õ', 'o')
                                year = int(match.group(2))
                                if year >= 2023 and month_name in self.month_names:
                                    if href.startswith('http'):
                                        url = href
                                    elif href.startswith('/'):
                                        url = f"https://www.ima.mg.gov.br{href}"
                                    else:
                                        url = f"{self.base_url}/{href}"
                                    
                                    if url not in seen_urls:
                                        seen_urls.add(url)
                                        links.append({
                                            'url': url,
                                            'month': self.month_names[month_name],
                                            'year': year,
                                            'month_name': month_name,
                                            'synthesized': False
                                        })
                                        logger.info(f"Found GTA file (from data attr): {month_name} {year} - {url}")
            
            # Deduplicate by year+month, preferring the real href scraped off the
            # page over a URL synthesized from data-id. The synthesized form
            # guesses the storage folder and filename and is often wrong (IMA
            # uses folder 1906 for 2026, 'marco' without the cedilla, and a
            # four-dash separator for some months), which silently yielded an
            # empty February and no March at all for 2026.
            best_by_period = {}
            for link in links:
                key = (link['year'], link['month'])
                incumbent = best_by_period.get(key)
                if incumbent is None or (incumbent.get('synthesized') and not link.get('synthesized')):
                    best_by_period[key] = link
                else:
                    logger.debug(f"Skipping duplicate: {link['year']}-{link['month']:02d}")

            links = list(best_by_period.values())
            
            # Sort by year, then month
            links.sort(key=lambda x: (x['year'], x['month']))
            
            # Log summary by year
            by_year = {}
            for link in links:
                year = link['year']
                if year not in by_year:
                    by_year[year] = []
                by_year[year].append(link['month'])
            
            logger.info(f"Found {len(links)} GTA files from 2023 onwards")
            for year in sorted(by_year.keys()):
                months = sorted(by_year[year])
                logger.info(f"  {year}: {len(months)} files - months: {months}")
            
            # Check for missing years - 2023 and 2024 might be in collapsed sections
            found_years = set(by_year.keys())
            expected_years = set(range(2023, datetime.now().year + 1))
            missing_years = expected_years - found_years
            
            if missing_years:
                logger.warning(f"Note: Files for years {sorted(missing_years)} may be in collapsed sections on the webpage.")
                logger.warning("These require JavaScript execution to load. Only currently visible files are being scraped.")
                logger.warning("To get all files, you may need to use a browser automation tool (Selenium/Playwright).")
            
            return links
            
        except Exception as e:
            logger.error(f"Error scraping download links: {str(e)}")
            raise
    
    def _download_excel(self, url: str, month: int, year: int, session: Optional[requests.Session] = None) -> Optional[pd.DataFrame]:
        """
        Download Excel file from URL and return as DataFrame.
        Returns None if download or parsing fails.
        
        Args:
            url: URL to download from
            month: Month number
            year: Year number
            session: Optional session to use (for thread-safe parallel downloads)
        """
        # Use provided session or fall back to instance session
        download_session = session if session is not None else self.session
        
        max_retries = 2  # Reduced retries - let parallel processing handle failures
        base_delay = 0.5  # Minimal delay for faster retries
        
        for attempt in range(max_retries):
            try:
                # Use stream=False for faster downloads (loads entire file at once)
                # Increased timeout to handle slow server responses
                if logger.level <= logging.DEBUG:
                    logger.debug(f"Attempt {attempt + 1}/{max_retries} for {year}-{month:02d}")
                
                # Very long timeout - server takes 5+ minutes to generate files
                response = download_session.get(url, timeout=300, verify=True, stream=False)
                response.raise_for_status()
                
                if logger.level <= logging.DEBUG:
                    logger.debug(f"Download successful for {year}-{month:02d}, size: {len(response.content)} bytes")
                
                # Check if response is valid
                if len(response.content) < 1000:
                    if logger.level <= logging.DEBUG:
                        logger.debug(f"Downloaded file seems too small for {year}-{month:02d}")
                    return None
                
                # Read Excel file into memory
                excel_file = io.BytesIO(response.content)
                
                # Try different Excel engines (openpyxl is fastest for .xlsx)
                df = None
                engines = ['openpyxl']  # Start with fastest, only try others if needed
                
                for engine in engines:
                    try:
                        excel_file.seek(0)
                        xls_file = pd.ExcelFile(excel_file, engine=engine)
                        df = self._find_and_read_poultry_sheet(xls_file, year, month)
                        if df is not None and not df.empty:
                            return df
                    except Exception as e:
                        logger.debug(f"Engine {engine} failed: {str(e)}")
                        # Try fallback engines only if openpyxl fails
                        if engine == 'openpyxl':
                            engines.extend(['xlrd', 'calamine'])
                        continue
                
                if df is None or df.empty:
                    logger.warning(f"Could not read poultry data from {year}-{month:02d}")
                    return None
                
            except (requests.exceptions.Timeout, requests.exceptions.RequestException) as e:
                if attempt < max_retries - 1:
                    delay = base_delay * (attempt + 1)  # Small linear backoff
                    if logger.level <= logging.DEBUG:
                        logger.debug(f"Retry {attempt + 1}/{max_retries} for {year}-{month:02d}: {type(e).__name__}")
                    time.sleep(delay)
                else:
                    # Don't log every failure - let parallel processing handle it
                    if logger.level <= logging.DEBUG:
                        logger.debug(f"Failed to download {year}-{month:02d} after {max_retries} attempts: {type(e).__name__}")
                    return None
            except Exception as e:
                logger.error(f"Error processing Excel file for {year}-{month:02d}: {str(e)}")
                return None
        
        return None
    
    def _find_and_read_poultry_sheet(self, xls_file: pd.ExcelFile, year: int, month: int) -> Optional[pd.DataFrame]:
        """
        Find the poultry (galinha) sheet in the Excel file and read it.
        Returns DataFrame with poultry data or None if not found.
        """
        # Look for sheet names containing poultry-related keywords
        poultry_keywords = ['galinha', 'ave', 'poultry', 'chicken', 'frango']
        
        poultry_sheet = None
        for sheet_name in xls_file.sheet_names:
            sheet_lower = sheet_name.lower().strip()
            # Check if any keyword matches
            if any(keyword in sheet_lower for keyword in poultry_keywords):
                poultry_sheet = sheet_name
                break
        
        # If no specific poultry sheet found, check if there's only one sheet (might be all poultry)
        if poultry_sheet is None and len(xls_file.sheet_names) == 1:
            logger.info(f"Only one sheet found in {year}-{month:02d}, assuming it contains poultry data")
            poultry_sheet = xls_file.sheet_names[0]
        
        if poultry_sheet is None:
            logger.warning(f"No poultry sheet found in {year}-{month:02d}. Available sheets: {xls_file.sheet_names}")
            # Try to read the first sheet anyway - might contain all species
            if xls_file.sheet_names:
                logger.info(f"Attempting to read first sheet '{xls_file.sheet_names[0]}' as fallback")
                poultry_sheet = xls_file.sheet_names[0]
            else:
                return None
        
        # Optimized: Most files use row 5 (index 4) as header, so try that first
        try:
            # Fast path: Try common header row first (row 5 = index 4)
            df = pd.read_excel(xls_file, sheet_name=poultry_sheet, header=4)
            
            # Quick validation: Check if we got valid columns
            if 'CÓDIGO' in df.columns or 'NOME' in df.columns:
                # Get type header row (row 4 = index 3) for type names
                df_raw_check = pd.read_excel(xls_file, sheet_name=poultry_sheet, header=None, nrows=5)
                if len(df_raw_check) > 3:
                    type_row = df_raw_check.iloc[3].astype(str).tolist()
                    df.attrs['type_names_row'] = type_row
                
                # Clean data quickly
                df = df.dropna(how='all')
                header_keywords = ['relatório', 'data', 'período', 'instituto']
                mask = df.astype(str).apply(
                    lambda row: not any(keyword in ' '.join(row.values).lower() for keyword in header_keywords),
                    axis=1
                )
                df = df[mask].reset_index(drop=True)
                
                if not df.empty:
                    return df
            
            # Fallback: If fast path didn't work, do full detection (rare case)
            df_raw = pd.read_excel(xls_file, sheet_name=poultry_sheet, header=None, nrows=10)
            
            if df_raw.empty:
                logger.warning(f"Sheet '{poultry_sheet}' is empty in {year}-{month:02d}")
                return None
            
            # Find header row
            header_row_idx = None
            type_header_row_idx = None
            
            for idx in range(min(10, len(df_raw))):
                row_values = df_raw.iloc[idx].astype(str).str.lower().values
                if any('código' in str(v) or 'codigo' in str(v) for v in row_values):
                    if any('nome' in str(v) for v in row_values):
                        header_row_idx = idx
                        if idx > 0:
                            prev_row = df_raw.iloc[idx-1].astype(str).values
                            if any(any(kw in str(v).lower() for kw in ['cria', 'engorda', 'reprodução', 'postura', 'abate']) for v in prev_row):
                                type_header_row_idx = idx - 1
                        break
            
            if header_row_idx is None:
                header_row_idx = 4  # Default
            
            # Read with proper header
            df = pd.read_excel(xls_file, sheet_name=poultry_sheet, header=header_row_idx)
            
            # Store type names if found
            if type_header_row_idx is not None:
                type_row = df_raw.iloc[type_header_row_idx].astype(str).tolist()
                df.attrs['type_names_row'] = type_row
            elif header_row_idx > 0:
                type_row = df_raw.iloc[header_row_idx - 1].astype(str).tolist()
                df.attrs['type_names_row'] = type_row
            
            # Clean data
            df = df.dropna(how='all')
            header_keywords = ['relatório', 'data', 'período', 'instituto', 'mineiro', 'agropecuária']
            mask = df.astype(str).apply(
                lambda row: not any(keyword in ' '.join(row.values).lower() for keyword in header_keywords),
                axis=1
            )
            df = df[mask].reset_index(drop=True)
            
            if df.empty:
                logger.warning(f"No data rows found after cleaning in {year}-{month:02d}")
                return None
            
            return df
        except Exception as e:
            logger.error(f"Error reading poultry sheet '{poultry_sheet}' from {year}-{month:02d}: {str(e)}")
            return None
    
    def _process_poultry_data(self, df: pd.DataFrame, year: int, month: int) -> pd.DataFrame:
        """
        Process the poultry DataFrame to extract required columns.
        Maps columns to: CityCode, CityName, Type, GTAs, Animals
        """
        if df.empty:
            logger.warning(f"Empty DataFrame for {year}-{month:02d}")
            return pd.DataFrame()
        
        # Log available columns for debugging (only in debug mode to reduce I/O)
        if logger.level <= logging.DEBUG:
            logger.debug(f"Available columns in {year}-{month:02d}: {list(df.columns)}")
            logger.debug(f"DataFrame shape: {df.shape}")
        
        # Try to identify columns by common patterns
        # Common column names in Portuguese GTA files:
        # - City: Município, Cidade, Cod_Municipio, CodMunicipio
        # - City Code: Código, Codigo, Cod_Municipio, IBGE
        # - Type/Finalidade: Finalidade, Tipo, Destino, Finalidade_Uso
        # - GTAs: Quantidade, Qtd, GTAs, Numero_GTAs
        # - Animals: Animais, Quantidade_Animais, Qtd_Animais
        
        result_rows = []
        
        # Try to find column mappings
        city_code_col = None
        city_name_col = None
        type_col = None
        gtas_col = None
        animals_col = None
        
        # First pass: look for exact matches
        for col in df.columns:
            col_str = str(col).strip()
            col_lower = col_str.lower()
            
            # City code - check for CÓDIGO (exact match first, then variations)
            if city_code_col is None:
                if col_str == 'CÓDIGO' or col_str == 'CODIGO':
                    city_code_col = col
                elif 'ibge' in col_lower:
                    city_code_col = col
                elif ('codigo' in col_lower or 'cod' in col_lower) and 'municipio' in col_lower:
                    city_code_col = col
                elif col_lower == 'código' or col_lower == 'codigo':
                    city_code_col = col
            
            # City name - check for NOME (exact match first)
            if city_name_col is None:
                if col_str == 'NOME':
                    city_name_col = col
                elif 'municipio' in col_lower and 'cod' not in col_lower and 'ibge' not in col_lower and 'codigo' not in col_lower:
                    city_name_col = col
                elif 'cidade' in col_lower and 'cod' not in col_lower:
                    city_name_col = col
                elif 'nome' in col_lower and 'municipio' in col_lower:
                    city_name_col = col
            
            # Type/Finalidade
            if type_col is None:
                if 'finalidade' in col_lower:
                    type_col = col
                elif 'tipo' in col_lower and 'animal' not in col_lower:
                    type_col = col
                elif 'destino' in col_lower:
                    type_col = col
            
            # GTAs count
            if gtas_col is None:
                if 'gta' in col_lower and 'animal' not in col_lower:
                    gtas_col = col
                elif 'quantidade' in col_lower and 'animal' not in col_lower:
                    gtas_col = col
                elif col_lower.startswith('qtd') and 'animal' not in col_lower:
                    gtas_col = col
            
            # Animals count
            if animals_col is None:
                if 'animal' in col_lower and ('quantidade' in col_lower or 'qtd' in col_lower):
                    animals_col = col
                elif 'quantidade' in col_lower and 'animal' in col_lower:
                    animals_col = col
        
        # Second pass: if still missing, try to infer from data types and position
        if city_code_col is None:
            # Look for first numeric column that could be a code
            for col in df.columns:
                if pd.api.types.is_numeric_dtype(df[col]) and df[col].min() > 0:
                    city_code_col = col
                    break
        
        if city_name_col is None:
            # Look for first text column
            for col in df.columns:
                if df[col].dtype == 'object' and col != type_col:
                    city_name_col = col
                    break
        
        # If still missing GTAs or Animals, look for numeric columns
        if gtas_col is None:
            for col in df.columns:
                if pd.api.types.is_numeric_dtype(df[col]) and col != city_code_col:
                    gtas_col = col
                    break
        
        if animals_col is None:
            # Look for another numeric column
            for col in df.columns:
                if pd.api.types.is_numeric_dtype(df[col]) and col != city_code_col and col != gtas_col:
                    animals_col = col
                    break
        
        # Log column mappings only in debug mode
        if logger.level <= logging.DEBUG:
            logger.debug(f"Column mappings for {year}-{month:02d}: "
                       f"CityCode={city_code_col}, CityName={city_name_col}, "
                       f"Type={type_col}, GTAs={gtas_col}, Animals={animals_col}")
        
        # Check if we have multiple GTAs/ANIMAIS columns (wide format)
        gtas_cols = [col for col in df.columns if str(col).upper().startswith('GTAS')]
        animals_cols = [col for col in df.columns if str(col).upper().startswith('ANIMAIS')]
        
        # If we have multiple pairs, we need to unpivot
        has_wide_format = len(gtas_cols) > 1 and len(animals_cols) > 1
        
        if has_wide_format:
            # Only log in debug mode to reduce I/O overhead
            if logger.level <= logging.DEBUG:
                logger.debug(f"Detected wide format with {len(gtas_cols)} GTAs columns and {len(animals_cols)} ANIMAIS columns")
            # Each pair represents a different type - need to unpivot
            # First, try to get type names from column names or need to infer
            # For now, we'll process each pair and assign a type based on position or column name
            
            # Get type names from header row if available
            type_names_row = df.attrs.get('type_names_row', None)
            
            # Find all GTAs columns and their corresponding ANIMAIS columns
            type_pairs = []
            for i, gta_col in enumerate(gtas_cols):
                # Find corresponding ANIMAIS column
                # GTAs.1 should pair with ANIMAIS.1, etc.
                gta_suffix = str(gta_col).replace('GTAs', '').replace('GTAS', '').strip()
                # Look for matching ANIMAIS column
                matching_animals_col = None
                for animals_col in animals_cols:
                    animals_suffix = str(animals_col).replace('ANIMAIS', '').replace('Animais', '').strip()
                    if gta_suffix == animals_suffix:
                        matching_animals_col = animals_col
                        break
                
                if matching_animals_col:
                    # Try to get type name from type_names_row
                    type_name = None
                    if type_names_row:
                        # Find the column index for this GTAs column
                        gta_col_idx = list(df.columns).index(gta_col)
                        if gta_col_idx < len(type_names_row):
                            type_name = type_names_row[gta_col_idx].strip()
                            # Clean up type name
                            if type_name and type_name.lower() not in ['nan', 'none', '']:
                                type_name = type_name.upper().strip()
                    
                    type_pairs.append({
                        'gta_col': gta_col,
                        'animals_col': matching_animals_col,
                        'type_suffix': gta_suffix,
                        'type_name': type_name
                    })
            
            # Log type pairs only in debug mode
            if logger.level <= logging.DEBUG:
                logger.debug(f"Found {len(type_pairs)} type pairs to process")
                if type_names_row:
                    logger.debug(f"Type names extracted: {[p['type_name'] for p in type_pairs[:5]]}")
        else:
            # Single pair format
            if gtas_col is None:
                gtas_col = gtas_cols[0] if gtas_cols else None
            if animals_col is None:
                animals_col = animals_cols[0] if animals_cols else None
        
        # Validate we have at least some essential columns
        if not has_wide_format and gtas_col is None and animals_col is None:
            logger.warning(f"Could not find GTAs or Animals columns in {year}-{month:02d}")
            return pd.DataFrame()
        
        if city_code_col is None or city_name_col is None:
            logger.warning(f"Missing city columns: CityCode={city_code_col}, CityName={city_name_col}")
            # Try to find by position
            if city_code_col is None:
                for col in df.columns:
                    if pd.api.types.is_numeric_dtype(df[col]) and len(str(df[col].iloc[0] if len(df) > 0 else '')) == 7:  # IBGE codes are 7 digits
                        city_code_col = col
                        break
            if city_name_col is None:
                for col in df.columns:
                    if df[col].dtype == 'object' and col != city_code_col:
                        city_name_col = col
                        break
        
        # Process each row
        for idx, row in df.iterrows():
            try:
                # Extract city info (same for all types in wide format)
                city_code = None
                if city_code_col and city_code_col in row:
                    val = row[city_code_col]
                    if pd.notna(val):
                        try:
                            city_code = str(int(float(val)))  # Handle numeric codes
                        except:
                            city_code = str(val).strip()
                
                city_name = None
                if city_name_col and city_name_col in row:
                    val = row[city_name_col]
                    if pd.notna(val):
                        city_name = str(val).strip()
                
                # Skip if no city info
                if not city_code and not city_name:
                    continue
                
                # Skip if city code/name looks like header
                if city_code and (city_code.lower() in ['código', 'codigo', 'nan'] or not city_code.isdigit()):
                    continue
                if city_name and city_name.lower() in ['nome', 'município', 'nan']:
                    continue
                
                if has_wide_format:
                    # Process each type pair
                    for pair in type_pairs:
                        gtas = pd.to_numeric(row[pair['gta_col']], errors='coerce')
                        animals = pd.to_numeric(row[pair['animals_col']], errors='coerce')
                        
                        # Skip if both are zero or NaN
                        if (pd.isna(gtas) or gtas == 0) and (pd.isna(animals) or animals == 0):
                            continue
                        
                        # Get type from pair
                        type_value = pair.get('type_name')
                        type_english = self._translate_type(type_value) if type_value else 'Other'
                        
                        result_rows.append({
                            'Year': year,
                            'Month': month,
                            'Date': pd.to_datetime(f"{year}-{month:02d}-01"),
                            'CityCode': city_code if city_code and city_code.lower() != 'nan' else None,
                            'CityName': city_name if city_name and city_name.lower() != 'nan' else None,
                            'Species': self.species,
                            'Type': type_english,
                            'GTAs': int(gtas) if not pd.isna(gtas) else 0,
                            'Animals': int(animals) if not pd.isna(animals) else 0,
                        })
                else:
                    # Single format - process normally
                    type_value = None
                    if type_col and type_col in row:
                        val = row[type_col]
                        if pd.notna(val):
                            type_value = str(val).upper().strip()
                    
                    gtas = None
                    if gtas_col and gtas_col in row:
                        gtas = pd.to_numeric(row[gtas_col], errors='coerce')
                    
                    animals = None
                    if animals_col and animals_col in row:
                        animals = pd.to_numeric(row[animals_col], errors='coerce')
                    
                    # Skip rows with missing essential data
                    if pd.isna(gtas) and pd.isna(animals):
                        continue
                    
                    # Skip if both are zero
                    if (gtas == 0 or pd.isna(gtas)) and (animals == 0 or pd.isna(animals)):
                        continue
                    
                    # Translate type
                    type_english = self._translate_type(type_value)
                    
                    result_rows.append({
                        'Year': year,
                        'Month': month,
                        'Date': pd.to_datetime(f"{year}-{month:02d}-01"),
                        'CityCode': city_code if city_code and city_code.lower() != 'nan' else None,
                        'CityName': city_name if city_name and city_name.lower() != 'nan' else None,
                        'Species': self.species,
                        'Type': type_english,
                        'GTAs': int(gtas) if not pd.isna(gtas) else 0,
                        'Animals': int(animals) if not pd.isna(animals) else 0,
                    })
            except Exception as e:
                logger.debug(f"Error processing row {idx} in {year}-{month:02d}: {str(e)}")
                continue
        
        if not result_rows:
            logger.info(f"No valid rows extracted from {year}-{month:02d} (all values are zero - no poultry GTAs issued for this month)")
            return pd.DataFrame()
        
        result_df = pd.DataFrame(result_rows)
        # Only log if we extracted data (reduce noise)
        if len(result_df) > 0:
            logger.debug(f"Extracted {len(result_df)} rows from {year}-{month:02d}")
        return result_df
    
    def _translate_type(self, type_value: Optional[str]) -> str:
        """Translate Portuguese type to English"""
        if not type_value or type_value == 'nan':
            return 'Other'
        
        type_upper = type_value.upper().strip()
        
        # Direct match
        if type_upper in self.type_translations:
            return self.type_translations[type_upper]
        
        # Partial match
        for pt_key, en_value in self.type_translations.items():
            if pt_key in type_upper:
                return en_value
        
        # Default
        logger.debug(f"Unknown type '{type_value}', defaulting to 'Other'")
        return 'Other'
    
    def list_all_files(self) -> List[Dict[str, any]]:
        """
        List all GTA files available from 2023 onwards without downloading.
        Useful for verification before processing.
        """
        logger.info("Listing all available GTA files from 2023 onwards...")
        links = self._scrape_download_links()
        
        # Create expected months list
        current_date = datetime.now()
        current_year = current_date.year
        current_month = current_date.month
        
        # Check for missing months
        expected_files = []
        for year in range(2023, current_year + 1):
            max_month = current_month if year == current_year else 12
            for month in range(1, max_month + 1):
                expected_files.append((year, month))
        
        found_files = {(link['year'], link['month']) for link in links}
        missing_files = [f for f in expected_files if f not in found_files]
        
        if missing_files:
            logger.warning(f"Missing {len(missing_files)} expected files:")
            for year, month in sorted(missing_files):
                month_name = [k for k, v in self.month_names.items() if v == month][0]
                logger.warning(f"  Missing: {month_name} {year}")
        else:
            logger.info("All expected files found!")
        
        return links
    
    def extract(self, min_year: int = 2023, max_year: Optional[int] = None) -> pd.DataFrame:
        """
        Main extraction method.
        Downloads GTA files from specified year range, extracts poultry data, and consolidates.
        
        Args:
            min_year: Minimum year to extract (default: 2023)
            max_year: Maximum year to extract (default: None, uses current year)
        """
        if max_year is None:
            max_year = datetime.now().year
        
        logger.info(f"Starting IMA GTA poultry data extraction for years {min_year}-{max_year}")
        
        # Step 1: Scrape download links
        links = self._scrape_download_links()
        
        # Filter by year range
        links = [link for link in links if min_year <= link['year'] <= max_year]
        logger.info(f"Filtered to {len(links)} files for years {min_year}-{max_year}")
        
        if not links:
            logger.warning("No GTA files found to download")
            return pd.DataFrame()
        
        # Step 2: Download and process files in parallel (BLAZING FAST MODE 🚀)
        def process_single_file(link_info: Dict) -> Optional[pd.DataFrame]:
            """Process a single file - designed for parallel execution"""
            url = link_info['url']
            month = link_info['month']
            year = link_info['year']
            
            try:
                # Create a session for this thread (thread-safe)
                thread_session = self._create_session()
                logger.debug(f"Starting download for {year}-{month:02d}")
                # Download Excel file using thread-local session
                df = self._download_excel(url, month, year, thread_session)
                logger.debug(f"Downloaded {year}-{month:02d}, processing...")
                
                if df is not None and not df.empty:
                    # Process poultry data
                    processed_df = self._process_poultry_data(df, year, month)
                    
                    if not processed_df.empty:
                        # Reduced logging - only log success in debug mode
                        if logger.level <= logging.DEBUG:
                            logger.debug(f"✅ {year}-{month:02d}: {len(processed_df)} rows")
                        return processed_df
                    else:
                        if logger.level <= logging.DEBUG:
                            logger.debug(f"⚠️ No poultry data from {year}-{month:02d}")
                        return None
                else:
                    if logger.level <= logging.DEBUG:
                        logger.debug(f"⚠️ Could not download/parse {year}-{month:02d}")
                    return None
                
            except Exception as e:
                # Only log errors in debug mode to reduce I/O overhead
                if logger.level <= logging.DEBUG:
                    logger.debug(f"❌ Error processing {year}-{month:02d}: {type(e).__name__}")
                return None
        
        # Process all files in parallel (balanced for speed and server stability)
        all_data = []
        max_workers = min(10, len(links))  # Reduced to 10 to avoid overwhelming server
        
        logger.info(f"🚀 Processing {len(links)} files in parallel with {max_workers} workers...")
        start_time = time.time()
        
        # Submit tasks first and log
        logger.info(f"Submitting {len(links)} download tasks...")
        
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            # Submit all tasks
            future_to_link = {}
            for i, link_info in enumerate(links):
                future = executor.submit(process_single_file, link_info)
                future_to_link[future] = link_info
                # Log first few submissions
                if i < 3:
                    logger.debug(f"Submitted task {i+1}: {link_info['year']}-{link_info['month']:02d}")
            
            logger.info(f"✅ All {len(future_to_link)} tasks submitted, waiting for results...")
            logger.info("⏳ Waiting for downloads to complete (server is slow - may take 5+ minutes per file)...")
            logger.info("📥 Files will be processed as they complete - you'll see progress updates")
            
            # Collect results as they complete with progress reporting
            completed = 0
            last_log_time = start_time
            last_heartbeat = start_time
            
            # Use as_completed to process results as they finish (non-blocking)
            # Process futures with heartbeat logging
            # Start a heartbeat thread to show we're alive
            heartbeat_stop = threading.Event()
            def heartbeat():
                while not heartbeat_stop.is_set():
                    time.sleep(30)  # Log every 30 seconds (less frequent since downloads are slow)
                    if not heartbeat_stop.is_set():
                        elapsed = time.time() - start_time
                        logger.info(f"💓 Still processing... ({completed}/{len(links)} completed in {elapsed:.0f}s, {len(all_data)} successful)")
            
            heartbeat_thread = threading.Thread(target=heartbeat, daemon=True)
            heartbeat_thread.start()
            
            try:
                for future in as_completed(future_to_link):
                    link_info = future_to_link[future]
                    try:
                        # Get result (should already be ready since as_completed yields completed futures)
                        result = future.result()
                        
                        if result is not None and not result.empty:
                            all_data.append(result)
                            elapsed = time.time() - start_time
                            logger.info(f"✅ {link_info['year']}-{link_info['month']:02d}: {len(result)} rows (completed in {elapsed:.0f}s)")
                        
                        completed += 1
                        
                        # Log progress after each completion (since downloads are slow)
                        current_time = time.time()
                        elapsed = current_time - start_time
                        success_count = len(all_data)
                        remaining = len(links) - completed
                        
                        # Calculate ETA based on average time per file
                        avg_time_per_file = elapsed / completed if completed > 0 else 0
                        eta = remaining * avg_time_per_file if avg_time_per_file > 0 else 0
                        
                        logger.info(f"📊 Progress: {completed}/{len(links)} files ({success_count} successful, {remaining} remaining, ETA: {eta/60:.1f} min)")
                        last_log_time = current_time
                        last_heartbeat = current_time
                    except Exception as e:
                        completed += 1
                        elapsed = time.time() - start_time
                        logger.warning(f"⚠️ Failed to process {link_info['year']}-{link_info['month']:02d} after {elapsed:.0f}s: {type(e).__name__}")
                        if logger.level <= logging.DEBUG:
                            logger.debug(f"Error details: {str(e)[:100]}")
            finally:
                # Stop heartbeat thread
                heartbeat_stop.set()
                heartbeat_thread.join(timeout=1)
            
            # Log final status
            elapsed_total = time.time() - start_time
            logger.info(f"⚡ Parallel processing completed in {elapsed_total:.1f}s ({len(links)/elapsed_total:.1f} files/sec)")
        
        # Step 3: Consolidate all data
        if not all_data:
            logger.warning("No data was extracted from any files")
            return pd.DataFrame()
        
        consolidated_df = pd.concat(all_data, ignore_index=True)
        
        # Ensure columns are in correct order
        columns_order = ['Year', 'Month', 'Date', 'CityCode', 'CityName', 'Species', 'Type', 'GTAs', 'Animals']
        consolidated_df = consolidated_df[columns_order]
        
        # Sort by date, then city
        consolidated_df = consolidated_df.sort_values(['Date', 'CityCode', 'Type']).reset_index(drop=True)
        
        # Step 4: Save to CSV
        save_dataset(consolidated_df, self.filename, index=False, encoding='utf-8-sig')
        logger.info(f"Saved consolidated poultry data to {self.filename}")
        logger.info(f"Total rows: {len(consolidated_df)}")
        logger.info(f"Date range: {consolidated_df['Date'].min()} to {consolidated_df['Date'].max()}")
        
        return consolidated_df


def run():
    """Entry point for the extractor"""
    try:
        with track_run("br_ima_gta_poultry") as stats:
            extractor = BrazilIMAGTAPoultryExtractor()
            df = extractor.extract()

            if df.empty:
                return df

            # Melt wide (GTAs, Animals) into long format. Each row becomes two
            # compatibility rows keyed by metric + city + type.
            long = df.melt(
                id_vars=["Date", "CityCode", "CityName", "Species", "Type"],
                value_vars=["GTAs", "Animals"],
                var_name="metric",
                value_name="value",
            ).dropna(subset=["value"])

            long = long.assign(
                dims=long.apply(
                    lambda r: {
                        "city_code": str(r["CityCode"]) if pd.notna(r["CityCode"]) else None,
                        "city_name": r["CityName"] if pd.notna(r["CityName"]) else None,
                        "type": r["Type"],
                        "metric": r["metric"],
                    },
                    axis=1,
                )
            ).rename(columns={"Date": "date"})[["date", "value", "dims"]]

            result = record_series(long, series_id="BR_IMA_GTA_POULTRY", run_id=stats["run_id"])
            stats["rows_written"] += result.rows_written
            stats["rows_added"] += result.rows_added
            stats["rows_revised"] += result.rows_revised

            max_date = df['Date'].max()
            logger.info(
                f"Latest data point: {max_date}. Compatibility hook: processed {result.rows_written}, "
                f"added {result.rows_added}, revised {result.rows_revised}"
            )
            return df

    except Exception as e:
        logger.error(f"Error running IMA GTA poultry extractor: {str(e)}")
        raise


if __name__ == "__main__":
    run()








