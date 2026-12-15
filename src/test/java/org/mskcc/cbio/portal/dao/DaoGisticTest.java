/*
 * Copyright (c) 2026 Memorial Sloan Kettering Cancer Center.
 *
 * SPDX-License-Identifier: Apache-2.0
 */

package org.mskcc.cbio.portal.dao;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import org.junit.Test;
import org.mockito.InOrder;
import org.mskcc.cbio.portal.model.CanonicalGene;
import org.mskcc.cbio.portal.model.Gistic;

import static org.junit.Assert.*;
import static org.mockito.Mockito.*;

public class DaoGisticTest {
    private static Gistic region(CanonicalGene... genes) {
        Gistic region = new Gistic();
        region.setInternalId(42);
        region.setGenes_in_ROI(new ArrayList<>(List.of(genes)));
        return region;
    }

    @Test
    public void sendsEveryRegionGenePairInOneBatch() throws Exception {
        // GIVEN one region with two gene associations
        Gistic region = region(new CanonicalGene(101L, "A"), new CanonicalGene(202L, "B"));
        Connection connection = mock(Connection.class);
        PreparedStatement insert = mock(PreparedStatement.class);
        when(connection.prepareStatement(anyString())).thenReturn(insert);

        // WHEN
        DaoGistic.addGisticGenes(region, connection);

        // THEN
        verify(connection).prepareStatement(contains("INSERT INTO gistic_to_gene"));
        InOrder rows = inOrder(insert);
        for (long id : List.of(101L, 202L)) {
            rows.verify(insert).setInt(1, 42);
            rows.verify(insert).setLong(2, id);
            rows.verify(insert).addBatch();
        }
        rows.verify(insert).executeBatch();
        rows.verify(insert).close();
        verify(insert, never()).executeUpdate();
    }

    @Test
    public void invalidGenePreventsPartialInsert() throws Exception {
        // GIVEN
        Gistic region = region(new CanonicalGene(101L, "A"), new CanonicalGene(-1L, "unknown"));
        Connection connection = mock(Connection.class);
        PreparedStatement insert = mock(PreparedStatement.class);
        when(connection.prepareStatement(anyString())).thenReturn(insert);

        // WHEN / THEN
        assertThrows(DaoException.class, () -> DaoGistic.addGisticGenes(region, connection));
        verify(insert, never()).executeBatch();
        verify(insert, never()).executeUpdate();
    }

    @Test
    public void reportsFailedBatchWithoutReplayingWrites() throws Exception {
        // GIVEN
        Gistic region = region(new CanonicalGene(101L, "A"));
        Connection connection = mock(Connection.class);
        PreparedStatement insert = mock(PreparedStatement.class);
        when(connection.prepareStatement(anyString())).thenReturn(insert);
        SQLException failure = new SQLException("write failed");
        when(insert.executeBatch()).thenThrow(failure);

        // WHEN / THEN
        DaoException error = assertThrows(DaoException.class,
                () -> DaoGistic.addGisticGenes(region, connection));
        assertSame(failure, error.getCause());
        verify(insert).executeBatch();
        verify(insert).close();
    }
}
