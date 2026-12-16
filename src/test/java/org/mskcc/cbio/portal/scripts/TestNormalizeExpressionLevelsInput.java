/* SPDX-License-Identifier: Apache-2.0 */
package org.mskcc.cbio.portal.scripts;

import java.io.File;
import java.nio.file.Files;
import java.util.List;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.mockito.MockedStatic;
import org.mskcc.cbio.portal.dao.DaoGeneOptimized;
import org.mskcc.cbio.portal.model.CanonicalGene;
import static org.junit.Assert.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

public class TestNormalizeExpressionLevelsInput {
    private static final String HEADER = "Hugo_Symbol\tEntrez_Gene_Id\tS1\tS2\tS3\tS4";

    @Rule public TemporaryFolder temp = new TemporaryFolder();

    private List<String> normalize(String... expressionLines) throws Exception {
        File copyNumber = temp.newFile();
        Files.write(copyNumber.toPath(),
            List.of(HEADER, "TP53\t7157\t0\t0\t0\t0", "AR\t367\t0\t0\t0\t0"));
        File expression = temp.newFile();
        Files.write(expression.toPath(), List.of(expressionLines));
        File zScores = temp.newFile();
        DaoGeneOptimized genes = mock(DaoGeneOptimized.class);
        when(genes.getGene(7157L)).thenReturn(new CanonicalGene(7157, "TP53"));
        when(genes.getGene(367L)).thenReturn(new CanonicalGene(367, "AR"));
        try (MockedStatic<DaoGeneOptimized> dao = mockStatic(DaoGeneOptimized.class)) {
            dao.when(DaoGeneOptimized::getInstance).thenReturn(genes);
            NormalizeExpressionLevels.main(new String[] {
                copyNumber.getPath(), expression.getPath(), zScores.getPath(), "NONE", "3"});
        }
        return Files.readAllLines(zScores.toPath());
    }

    @Test public void firstGeneIsKeptWhenNoDescriptionLineFollowsTheHeader() throws Exception {
        assertEquals(
            List.of(
                HEADER,
                "TP53\t7157\t-1.1619\t-0.3873\t0.3873\t1.1619",
                "AR\t367\t1.1619\t0.3873\t-0.3873\t-1.1619"),
            normalize(HEADER, "TP53\t7157\t1\t2\t3\t4", "AR\t367\t4\t3\t2\t1"));
    }

    @Test public void tcgaDescriptionLineIsSkipped() throws Exception {
        assertEquals(
            List.of(HEADER, "TP53\t7157\t-1.1619\t-0.3873\t0.3873\t1.1619"),
            normalize(
                HEADER,
                "Composite Element REF\tsignal\tsignal\tsignal\tsignal\tsignal",
                "TP53\t7157\t1\t2\t3\t4"));
    }

    @Test public void missingExpressionValueStaysNotAvailable() throws Exception {
        assertEquals(
            List.of(HEADER, "AR\t367\t-1.0000\t0.0000\t1.0000\tNA"),
            normalize(
                HEADER,
                "Composite Element REF\tsignal\tsignal\tsignal\tsignal\tsignal",
                "AR\t367\t1\t2\t3\tNA"));
    }
}
