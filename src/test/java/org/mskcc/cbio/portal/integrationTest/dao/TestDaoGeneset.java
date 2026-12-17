/*
 * This file is part of cBioPortal.
 *
 * SPDX-License-Identifier: Apache-2.0
 */

package org.mskcc.cbio.portal.integrationTest.dao;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;

import java.io.File;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mskcc.cbio.portal.dao.DaoGeneset;
import org.mskcc.cbio.portal.dao.JdbcUtil;
import org.mskcc.cbio.portal.integrationTest.IntegrationTestBase;
import org.mskcc.cbio.portal.scripts.ImportGenesetData;
import org.mskcc.cbio.portal.scripts.ImportGenesetHierarchy;
import org.mskcc.cbio.portal.util.ProgressMonitor;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.test.context.junit4.SpringJUnit4ClassRunner;

/** Tests the removal of the gene sets, which happens before a new version of them is imported. */
@RunWith(SpringJUnit4ClassRunner.class)
@ContextConfiguration(locations = {"classpath:/applicationContext-dao.xml"})
public class TestDaoGeneset extends IntegrationTestBase {

    // both belong to study_tcga_pub in seed_mini.sql
    private static final int GSVA_SCORES_PROFILE_ID = 11;
    private static final int GSVA_PVALUES_PROFILE_ID = 12;

    private static final String GSVA_PROFILE_IDS = "(" + GSVA_SCORES_PROFILE_ID + ", " + GSVA_PVALUES_PROFILE_ID + ")";

    /** Everything that belongs to gene sets, as a table with a condition. */
    private static final List<String> GENESET_ROWS = List.of(
            "geneset",
            "geneset_gene",
            "geneset_hierarchy_node",
            "geneset_hierarchy_leaf",
            "genetic_entity WHERE entity_type = 'GENESET'",
            "genetic_profile WHERE genetic_alteration_type = 'GENESET_SCORE'",
            "genetic_profile_link WHERE referred_genetic_profile_id IN " + GSVA_PROFILE_IDS,
            "genetic_profile_samples WHERE genetic_profile_id IN " + GSVA_PROFILE_IDS,
            "genetic_alteration WHERE genetic_profile_id IN " + GSVA_PROFILE_IDS,
            "sample_profile WHERE genetic_profile_id IN " + GSVA_PROFILE_IDS);

    private static final List<String> OTHER_ROWS = List.of(
            "genetic_entity WHERE entity_type != 'GENESET'",
            "genetic_profile WHERE genetic_alteration_type != 'GENESET_SCORE'",
            "genetic_profile_samples WHERE genetic_profile_id NOT IN " + GSVA_PROFILE_IDS,
            "genetic_alteration WHERE genetic_profile_id NOT IN " + GSVA_PROFILE_IDS,
            "sample_profile WHERE genetic_profile_id NOT IN " + GSVA_PROFILE_IDS);

    @Test
    public void deleteAllRecordsRemovesEverythingThatBelongsToGenesets() throws Exception {
        ProgressMonitor.setConsoleMode(false);
        importGenesetsWithScores();
        for (String rows : GENESET_ROWS) {
            assertNotEquals(rows, 0, countRows(rows));
        }
        Map<String, Long> otherRowsBefore = countOtherRows();

        DaoGeneset.deleteAllRecords();

        for (String rows : GENESET_ROWS) {
            assertEquals(rows, 0, countRows(rows));
        }
        assertEquals(otherRowsBefore, countOtherRows());
    }

    private static void importGenesetsWithScores() throws Exception {
        ImportGenesetData.importData(
                new File("src/test/resources/genesets/unit-test-geneset-hierarchy_genesets.gmt"), false, true);
        ImportGenesetHierarchy.importData(
                new File("src/test/resources/genesets/unit-test-geneset-hierarchy_tree.yaml"), false);
        int genesetEntityId = DaoGeneset.getGenesetByExternalId("UNITTEST_GENESET8").getGeneticEntityId();
        execute("INSERT INTO genetic_profile_link (referring_genetic_profile_id, referred_genetic_profile_id, "
                + "reference_type) VALUES (" + GSVA_PVALUES_PROFILE_ID + ", " + GSVA_SCORES_PROFILE_ID
                + ", 'STATISTIC')");
        execute("INSERT INTO genetic_alteration (genetic_profile_id, genetic_entity_id, `values`) VALUES ("
                + GSVA_SCORES_PROFILE_ID + ", " + genesetEntityId + ", '0.5,')");
        execute("INSERT INTO sample_profile (sample_id, genetic_profile_id) VALUES (1, "
                + GSVA_SCORES_PROFILE_ID + ")");
    }

    private static Map<String, Long> countOtherRows() {
        return OTHER_ROWS.stream().collect(Collectors.toMap(Function.identity(), TestDaoGeneset::countRows));
    }

    private static long countRows(String tableWithCondition) {
        Connection connection = null;
        PreparedStatement statement = null;
        ResultSet resultSet = null;
        try {
            connection = JdbcUtil.getDbConnection(TestDaoGeneset.class);
            statement = connection.prepareStatement("SELECT count(*) FROM " + tableWithCondition);
            resultSet = statement.executeQuery();
            resultSet.next();
            return resultSet.getLong(1);
        } catch (SQLException e) {
            throw new IllegalStateException("Could not count the rows of " + tableWithCondition, e);
        } finally {
            JdbcUtil.closeAll(TestDaoGeneset.class, connection, statement, resultSet);
        }
    }

    private static void execute(String sql) throws SQLException {
        Connection connection = null;
        PreparedStatement statement = null;
        try {
            connection = JdbcUtil.getDbConnection(TestDaoGeneset.class);
            statement = connection.prepareStatement(sql);
            statement.executeUpdate();
        } finally {
            JdbcUtil.closeAll(TestDaoGeneset.class, connection, statement, null);
        }
    }
}
