package org.uniprot.store.spark.indexer.uniprot;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.solr.common.SolrInputDocument;
import org.junit.jupiter.api.Test;
import org.uniprot.store.search.document.uniprot.UniProtDocument;
import org.uniprot.store.spark.indexer.common.util.SolrUtils;

class UniProtEmbeddingsIndexIT {

    @Test
    void serializesDocumentsWithAndWithoutEmbeddings() {
        UniProtDocument withVector = new UniProtDocument();
        withVector.accession = "P12345";
        withVector.embeddings = java.util.Collections.nCopies(768, 0.1f);

        SolrInputDocument withVectorSolrDoc = SolrUtils.convertToSolrInputDocument(withVector);
        assertTrue(withVectorSolrDoc.containsKey("embeddings"));
        assertEquals(768, withVectorSolrDoc.getFieldValues("embeddings").size());

        UniProtDocument withoutVector = new UniProtDocument();
        withoutVector.accession = "Q12345";

        SolrInputDocument withoutVectorSolrDoc =
                SolrUtils.convertToSolrInputDocument(withoutVector);
        assertNull(withoutVectorSolrDoc.getFieldValue("embeddings"));
    }
}
