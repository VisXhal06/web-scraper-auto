"""Niche discovery: search API -> candidate company websites -> contacts pipeline.

``scrape-tool find "<niche>"`` searches the web (Serper Search API), turns result
URLs into a deduplicated company catalog, and runs the existing contacts pipeline
on it. The API key lives only in ``.env`` / CI secrets as ``SEARCH_API_KEY``.
"""
