CREATE TABLE [dbo].[CarrierMailDrafts] (
    [id]             INT            IDENTITY (1, 1) NOT NULL,
    [year]           INT            NOT NULL,
    [weekNumber]     NVARCHAR (8)   NOT NULL,
    [requestedAt]    DATETIME2 (0)  NOT NULL,
    [requestedBy]    NVARCHAR (200) NULL,
    [result]         NVARCHAR (10)  NOT NULL,
    [message]        NVARCHAR (500) NOT NULL,
    [waybills]       INT            NULL,
    [draftId]        NVARCHAR (400) NULL,
    [statusText]     NVARCHAR (120) NULL,
    [requestedAtUtc] DATETIME2 (0)  NULL,
    PRIMARY KEY CLUSTERED ([id] ASC)
);


GO

