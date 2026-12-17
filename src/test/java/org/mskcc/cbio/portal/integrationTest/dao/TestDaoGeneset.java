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

    private static final int GSVA_PROFILE_ID = 990001;
    private static final int OTHER_PROFILE_ID = 2;

    private static final List<String> TABLES = List.of(
            "geneset",
            "geneset_gene",
            "geneset_hierarchy_node",
            "geneset_hierarchy_leaf",
            "genetic_entity",
            "genetic_profile",
            "genetic_profile_link",
            "genetic_profile_samples",
            "genetic_alteration",
            "sample_profile");

    @Test
    public void deleteAllRecordsRestoresTheDatabaseWithoutGenesets() throws Exception {
        ProgressMonitor.setConsoleMode(false);
        Map<String, Long> countsWithoutGenesets = countRows();

        importGenesetsWithScores();
        Map<String, Long> countsWithGenesets = countRows();
        for (String table : TABLES) {
            assertNotEquals(table, countsWithoutGenesets.get(table), countsWithGenesets.get(table));
        }

        DaoGeneset.deleteAllRecords();

        assertEquals(countsWithoutGenesets, countRows());
    }

    private static void importGenesetsWithScores() throws Exception {
        ImportGenesetData.importData(
                new File("src/test/resources/genesets/unit-test-geneset-hierarchy_genesets.gmt"), false, true);
        ImportGenesetHierarchy.importData(
                new File("src/test/resources/genesets/unit-test-geneset-hierarchy_tree.yaml"), false);
        int genesetEntityId = DaoGeneset.getGenesetByExternalId("UNITTEST_GENESET8").getGeneticEntityId();
        execute("INSERT INTO genetic_profile (genetic_profile_id, stable_id, cancer_study_id, "
                + "genetic_alteration_type, datatype, name) VALUES ("
                + GSVA_PROFILE_ID + ", 'study_tcga_pub_gsva_scores', 1, 'GENESET_SCORE', 'GSVA-SCORE', 'GSVA scores')");
        execute("INSERT INTO genetic_profile_link (referring_genetic_profile_id, referred_genetic_profile_id, "
                + "reference_type) VALUES (" + OTHER_PROFILE_ID + ", " + GSVA_PROFILE_ID + ", 'STATISTIC')");
        execute("INSERT INTO genetic_profile_samples (genetic_profile_id, ordered_sample_list) VALUES ("
                + GSVA_PROFILE_ID + ", '1,')");
        execute("INSERT INTO genetic_alteration (genetic_profile_id, genetic_entity_id, `values`) VALUES ("
                + GSVA_PROFILE_ID + ", " + genesetEntityId + ", '0.5,')");
        execute("INSERT INTO sample_profile (sample_id, genetic_profile_id) VALUES (1, " + GSVA_PROFILE_ID + ")");
    }

    private static Map<String, Long> countRows() {
        return TABLES.stream().collect(Collectors.toMap(Function.identity(), TestDaoGeneset::countRows));
    }

    private static long countRows(String table) {
        Connection connection = null;
        PreparedStatement statement = null;
        ResultSet resultSet = null;
        try {
            connection = JdbcUtil.getDbConnection(TestDaoGeneset.class);
            statement = connection.prepareStatement("SELECT count(*) FROM " + table);
            resultSet = statement.executeQuery();
            resultSet.next();
            return resultSet.getLong(1);
        } catch (SQLException e) {
            throw new IllegalStateException("Could not count the rows of " + table, e);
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
