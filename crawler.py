import asyncio
import aiohttp
import json
import hashlib
import os
import re
from datetime import datetime, timedelta
from urllib.parse import urljoin, urlparse, urlunparse
from bs4 import BeautifulSoup
from typing import Set, Dict, List, Optional
import time

class WebCrawler:
    def __init__(self, base_url: str, config: Optional[Dict] = None):
        """
        Initialize the web crawler with configuration
        """
        self.base_url = self._normalize_url(base_url)
        self.domain = urlparse(self.base_url).netloc
        self.base_domain = '.'.join(self.domain.split('.')[-2:])  # Get base domain for subdomain handling
        
        # Default configuration
        self.config = {
            "max_depth": 3,
            "max_workers": 10,
            "timeout": 30,
            "cache_ttl": 86400,  # 24 hours
            "include_subdomains": True,
            "excluded_tags": ['header', 'footer', 'nav', 'script', 'style', 'noscript'],
            "delay_between_requests": 0.1  # Small delay to be polite
        }
        
        if config:
            self.config.update(config)
        
        self.visited_urls: Set[str] = set()
        self.url_depth: Dict[str, int] = {}
        self.semaphore = asyncio.Semaphore(self.config["max_workers"])
        
    def _normalize_url(self, url: str) -> str:
        """Normalize URL for consistency"""
        parsed = urlparse(url)
        # Remove fragment and normalize path
        normalized = urlunparse((
            parsed.scheme or 'https',
            parsed.netloc,
            parsed.path.rstrip('/') or '/',
            parsed.params,
            parsed.query,
            ''  # Remove fragment
        ))
        return normalized
    
    def _is_valid_url(self, url: str) -> bool:
        """Check if URL should be crawled"""
        if not url or url.startswith(('#', 'javascript:', 'mailto:', 'tel:')):
            return False
        
        parsed = urlparse(url)
        
        # Check if it's the same domain or subdomain
        if self.config["include_subdomains"]:
            return self.base_domain in parsed.netloc
        else:
            return parsed.netloc == self.domain
    
    def _extract_text_hierarchy(self, soup: BeautifulSoup) -> Dict:
        """Extract text content preserving hierarchical structure"""
        # Remove excluded tags
        for tag in self.config["excluded_tags"]:
            for element in soup.find_all(tag):
                element.decompose()
        
        content = {
            "sections": []
        }
        
        # Find main content area (try common patterns)
        main_content = (
            soup.find('main') or 
            soup.find('article') or 
            soup.find('div', {'class': re.compile(r'content|main', re.I)}) or 
            soup.find('body')
        )
        
        if not main_content:
            main_content = soup
        
        current_section = None
        
        for element in main_content.descendants:
            if element.name is None:  # Text node
                continue
                
            # Headers create new sections
            if element.name in ['h1', 'h2', 'h3', 'h4', 'h5', 'h6']:
                if current_section:
                    content["sections"].append(current_section)
                current_section = {
                    "heading": element.get_text(strip=True),
                    "heading_level": element.name,
                    "paragraphs": [],
                    "lists": [],
                    "buttons": []
                }
            
            # Add content to current section
            elif current_section:
                if element.name == 'p':
                    text = element.get_text(strip=True)
                    if text and text not in current_section["paragraphs"]:
                        current_section["paragraphs"].append(text)
                
                elif element.name in ['ul', 'ol']:
                    items = [li.get_text(strip=True) for li in element.find_all('li', recursive=False)]
                    if items:
                        current_section["lists"].append({
                            "type": element.name,
                            "items": items
                        })
                
                elif element.name in ['button', 'input'] and element.get('type') == 'button':
                    button_text = element.get_text(strip=True) or element.get('value', '')
                    if button_text and button_text not in current_section["buttons"]:
                        current_section["buttons"].append(button_text)
            
            # If no section exists yet, create a default one
            elif element.name in ['p', 'ul', 'ol']:
                if not current_section:
                    current_section = {
                        "heading": "",
                        "heading_level": "",
                        "paragraphs": [],
                        "lists": [],
                        "buttons": []
                    }
                
                if element.name == 'p':
                    text = element.get_text(strip=True)
                    if text:
                        current_section["paragraphs"].append(text)
                elif element.name in ['ul', 'ol']:
                    items = [li.get_text(strip=True) for li in element.find_all('li', recursive=False)]
                    if items:
                        current_section["lists"].append({
                            "type": element.name,
                            "items": items
                        })
        
        # Add the last section
        if current_section and (current_section["paragraphs"] or current_section["lists"] or current_section["heading"]):
            content["sections"].append(current_section)
        
        # Clean up empty sections
        content["sections"] = [s for s in content["sections"] if 
                              s["heading"] or s["paragraphs"] or s["lists"] or s["buttons"]]
        
        return content
    
    def _extract_links(self, soup: BeautifulSoup, current_url: str) -> Set[str]:
        """Extract all valid links from the page"""
        links = set()
        for tag in soup.find_all('a', href=True):
            url = urljoin(current_url, tag['href'])
            normalized_url = self._normalize_url(url)
            if self._is_valid_url(normalized_url):
                links.add(normalized_url)
        return links
    
    async def _fetch_page(self, session: aiohttp.ClientSession, url: str) -> Optional[str]:
        """Fetch a single page with error handling"""
        try:
            async with self.semaphore:
                await asyncio.sleep(self.config["delay_between_requests"])
                async with session.get(
                    url, 
                    timeout=aiohttp.ClientTimeout(total=self.config["timeout"]),
                    ssl=False
                ) as response:
                    if response.status == 200:
                        return await response.text()
                    else:
                        print(f"Failed to fetch {url}: Status {response.status}")
                        return None
        except Exception as e:
            print(f"Error fetching {url}: {str(e)}")
            return None
    
    async def _crawl_page(self, session: aiohttp.ClientSession, url: str, depth: int) -> Optional[Dict]:
        """Crawl a single page and extract content"""
        if url in self.visited_urls or depth > self.config["max_depth"]:
            return None
        
        self.visited_urls.add(url)
        self.url_depth[url] = depth
        
        print(f"Crawling: {url} (depth: {depth})")
        
        html = await self._fetch_page(session, url)
        if not html:
            return None
        
        soup = BeautifulSoup(html, 'html.parser')
        
        # Extract title
        title = ""
        if soup.title:
            title = soup.title.get_text(strip=True)
        
        # Extract content
        content = self._extract_text_hierarchy(soup)
        
        # Extract links for further crawling
        links = self._extract_links(soup, url)
        
        # Prepare page data
        page_data = {
            "url": url,
            "title": title,
            "depth": depth,
            "content": content,
            "children": []
        }
        
        # Crawl child pages
        if depth < self.config["max_depth"]:
            tasks = []
            for link in links:
                if link not in self.visited_urls:
                    tasks.append(self._crawl_page(session, link, depth + 1))
            
            if tasks:
                children_results = await asyncio.gather(*tasks)
                page_data["children"] = [child for child in children_results if child]
        
        return page_data
    
    def _check_cache(self) -> Optional[Dict]:
        """Check if cached data exists and is valid"""
        cache_dir = os.path.join("data", self._sanitize_filename(self.domain))
        cache_file = os.path.join(cache_dir, "scraped_content.json")
        
        if os.path.exists(cache_file):
            # Check file modification time
            file_time = os.path.getmtime(cache_file)
            if time.time() - file_time < self.config["cache_ttl"]:
                print(f"Loading from cache: {cache_file}")
                with open(cache_file, 'r', encoding='utf-8') as f:
                    return json.load(f)
        return None
    
    def _save_results(self, data: Dict):
        """Save results to file system"""
        # Create directory structure
        cache_dir = os.path.join("data", self._sanitize_filename(self.domain))
        os.makedirs(cache_dir, exist_ok=True)
        
        # Add metadata
        data["scraped_at"] = datetime.now().isoformat()
        data["total_pages"] = len(self.visited_urls)
        data["max_depth_reached"] = max(self.url_depth.values()) if self.url_depth else 0
        
        # Save to file
        cache_file = os.path.join(cache_dir, "scraped_content.json")
        with open(cache_file, 'w', encoding='utf-8') as f:
            json.dump(data, f, indent=2, ensure_ascii=False)
        
        print(f"Results saved to: {cache_file}")
        return cache_file
    
    def _sanitize_filename(self, filename: str) -> str:
        """Sanitize domain name for use as filename"""
        # Replace dots with underscores and remove invalid characters
        return re.sub(r'[^\w\-_]', '_', filename)
    
    async def crawl(self) -> Dict:
        """Main crawl function"""
        # Check cache first
        cached_data = self._check_cache()
        if cached_data:
            return cached_data
        
        print(f"Starting crawl of {self.base_url}")
        print(f"Configuration: max_depth={self.config['max_depth']}, max_workers={self.config['max_workers']}")
        
        # Create session and start crawling
        connector = aiohttp.TCPConnector(limit=self.config["max_workers"])
        async with aiohttp.ClientSession(connector=connector) as session:
            result = await self._crawl_page(session, self.base_url, 0)
        
        if result:
            # Save results
            self._save_results(result)
            return result
        else:
            return {"error": "Failed to crawl the website"}


async def main():
    """Example usage"""
    # Example configuration
    config = {
        "max_depth": 2,  # Crawl depth
        "max_workers": 10,  # Concurrent connections
        "include_subdomains": True
    }
    
    # Example: Crawl a website
    #url = input("Enter the website URL to crawl: ").strip()
    url = "https://lucidplus.com"
    
    if not url.startswith(('http://', 'https://')):
        url = 'https://' + url
    
    crawler = WebCrawler(url, config)
    result = await crawler.crawl()
    
    print(f"\nCrawling complete!")
    print(f"Total pages crawled: {result.get('total_pages', 0)}")
    print(f"Max depth reached: {result.get('max_depth_reached', 0)}")
    
    return result


if __name__ == "__main__":
    # Run the crawler
    asyncio.run(main())