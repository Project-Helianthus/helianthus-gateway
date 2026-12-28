## Portal graph navigation reads the gateway's records

The Portal now loads the installation tree, planes, lenses and resource relations from the gateway. Before, it refused every answer, because the gateway returns each graph record as a JSON string and names catalog members differently than the page expected. A lens that declares no depth is read to the traversal bound. An invalid or incomplete record, an API error, a page from another cut or pages that contradict each other are refused, and the last valid view stays.
